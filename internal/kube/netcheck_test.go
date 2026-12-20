package kube

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"agent-sandbox/internal/model"
)

// probeClient finishes every probe pod it is asked to create with the given exit code, as the
// kubelet would after running the probe script, and counts the probes.
func probeClient(exit int32, probes *int) *fake.Clientset {
	client := fake.NewSimpleClientset()
	client.PrependReactor("create", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		pod := a.(k8stesting.CreateAction).GetObject().(*corev1.Pod)
		if pod.Labels[LabelRole] == RoleNetcheck {
			*probes++
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "probe", State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: exit, Message: "gateway=ok api_open=3/3"}}}}
		}
		return false, nil, nil // the tracker stores the object as changed here
	})
	return client
}

// On the cluster network no agent pod is created while a probe under the agents' policy reaches
// the Kubernetes API; the refusal names the cause.
func TestNoAgentPodWhenNetworkPolicyIsNotEnforced(t *testing.T) {
	probes := 0
	rt := &Runtime{Client: probeClient(3, &probes), Cfg: PodConfig{Namespace: "agents", Image: "agent:1", GatewayIP: "10.96.77.1", CheckNetworkPolicy: true}}
	_, err := rt.CreatePod(context.Background(), &model.Sandbox{ID: "sb_open", Slug: "dev", Tenant: "acme", Launch: &model.Launch{}})
	if !errors.Is(err, ErrPolicyNotEnforced) || !strings.Contains(err.Error(), "api_open=3/3") {
		t.Fatalf("CreatePod on an open network: %v", err)
	}
	pods, _ := rt.Client.CoreV1().Pods("agents").List(context.Background(), metav1.ListOptions{})
	for _, p := range pods.Items {
		if p.Labels[LabelRole] == "agent" {
			t.Fatalf("agent pod %s created on an open network", p.Name)
		}
		if p.Labels[LabelRole] == RoleNetcheck {
			t.Fatalf("probe pod %s left behind", p.Name)
		}
	}
	// The failure is cached for a while: a second wake does not start another probe at once.
	_, _ = rt.CreatePod(context.Background(), &model.Sandbox{ID: "sb_open2", Slug: "dev", Tenant: "acme", Launch: &model.Launch{}})
	if probes != 1 {
		t.Fatalf("probes: %d, want 1 (failure cached)", probes)
	}
}

// With the policy enforced agent pods are created; the probe runs once for many pods.
func TestAgentPodsAfterThePolicyIsSeenEnforced(t *testing.T) {
	probes := 0
	rt := &Runtime{Client: probeClient(0, &probes), Cfg: PodConfig{Namespace: "agents", Image: "agent:1", GatewayIP: "10.96.77.1", CheckNetworkPolicy: true}}
	for _, id := range []string{"sb_a", "sb_b"} {
		if _, err := rt.CreatePod(context.Background(), &model.Sandbox{ID: id, Slug: "dev", Tenant: "acme", Launch: &model.Launch{}}); err != nil {
			t.Fatal(err)
		}
	}
	if probes != 1 {
		t.Fatalf("probes: %d, want 1", probes)
	}
}

// A probe that could not decide (it exited otherwise) gives no verdict and is not cached.
func TestUndecidedProbeIsRetried(t *testing.T) {
	probes := 0
	rt := &Runtime{Client: probeClient(1, &probes), Cfg: PodConfig{Namespace: "agents", Image: "agent:1", GatewayIP: "10.96.77.1", CheckNetworkPolicy: true}}
	for i := 0; i < 2; i++ {
		err := rt.EnsureNetworkPolicy(context.Background())
		if err == nil || errors.Is(err, ErrPolicyNotEnforced) {
			t.Fatalf("undecided probe: %v", err)
		}
	}
	if probes != 2 {
		t.Fatalf("probes: %d, want 2 (no verdict, no cache)", probes)
	}
}
