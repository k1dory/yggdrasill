package kube

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"agent-sandbox/internal/model"
)

// With a NetworkAttachment the pod's only network is the sandbox VLAN (Multus default network);
// without one it stays on the cluster network, where the chart's NetworkPolicy isolates it. DNS
// is the gateway's either way.
func TestPodNetworkFollowsTheAttachment(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ attachment, gateway string }{
		{"agents/sandbox-vlan", "10.77.77.1"},
		{"", "10.96.77.1"},
	} {
		client := fake.NewSimpleClientset()
		rt := &Runtime{Client: client, Cfg: PodConfig{Namespace: "agents", Image: "agent:default", GatewayIP: tc.gateway, NetworkAttachment: tc.attachment}}
		name, err := rt.CreatePod(ctx, &model.Sandbox{ID: "sb_net", Slug: "dev", Tenant: "acme", Launch: &model.Launch{}})
		if err != nil {
			t.Fatal(err)
		}
		pod, _ := client.CoreV1().Pods("agents").Get(ctx, name, metav1.GetOptions{})
		got, ok := pod.Annotations["v1.multus-cni.io/default-network"]
		if tc.attachment == "" && ok {
			t.Fatalf("cluster network: Multus annotation %q set", got)
		}
		if tc.attachment != "" && got != tc.attachment {
			t.Fatalf("VLAN: Multus annotation %q, want %q", got, tc.attachment)
		}
		if pod.Annotations[AnnotationVersion] != "agent:default" {
			t.Fatalf("version annotation lost: %v", pod.Annotations)
		}
		if ns := pod.Spec.DNSConfig.Nameservers; len(ns) != 1 || ns[0] != tc.gateway {
			t.Fatalf("DNS %v, want the gateway %s", ns, tc.gateway)
		}
	}
}
