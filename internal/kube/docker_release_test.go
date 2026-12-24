package kube

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"agent-sandbox/internal/model"
)

const testPolicy = "ns-sandboxd-pods"

// policyDenial is a refusal as the API server's ValidatingAdmissionPolicy plugin makes it.
func policyDenial(policy, rule string, reason metav1.StatusReason) error {
	message := "ValidatingAdmissionPolicy '" + policy + "' with binding '" + policy + "' denied request: " + rule
	err := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "agent", errors.New(message))
	err.ErrStatus.Reason, err.ErrStatus.Code = reason, 422
	err.ErrStatus.Details.Causes = append(err.ErrStatus.Details.Causes, metav1.StatusCause{Message: message})
	return err
}

// refusing is a runtime whose cluster answers the first len(refusals) requests for a pod with
// them, the last one for ever when always is set.
func refusing(always bool, refusals ...error) (rt *Runtime, asked *int) {
	client, n := fake.NewSimpleClientset(), 0
	client.PrependReactor("create", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		n++
		if n > len(refusals) && !always {
			return false, nil, nil
		}
		return true, nil, refusals[min(n, len(refusals))-1]
	})
	return &Runtime{Client: client, Cfg: PodConfig{Namespace: "ns", Image: "agent:test", GatewayIP: "10.77.77.1",
		Docker: &DockerConfig{Image: "engine:test", SeccompProfile: "p.json", TUNResource: "example.com/tun", AdmissionPolicy: testPolicy}}}, &n
}

func createDockerPod(ctx context.Context, rt *Runtime) (time.Duration, error) {
	start := time.Now()
	_, err := rt.CreatePod(ctx, &model.Sandbox{ID: "sb_docker", Slug: "dev", Tenant: "acme"})
	return time.Since(start), err
}

func TestAnotherReleasesPolicyIsWaitedOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		denial := policyDenial(testPolicy, otherRelease, metav1.StatusReasonInvalid)
		rt, asked := refusing(false, denial, denial)
		if _, err := createDockerPod(t.Context(), rt); err != nil || *asked != 3 {
			t.Errorf("%d requests, %v", *asked, err)
		}
		pods, err := rt.Client.CoreV1().Pods("ns").List(t.Context(), metav1.ListOptions{})
		if err != nil || len(pods.Items) != 1 {
			t.Errorf("%d pods, %v", len(pods.Items), err)
		}
	})
}

func TestTheWaitForAnotherReleasesPolicyEnds(t *testing.T) {
	denial := policyDenial(testPolicy, otherRelease, metav1.StatusReasonInvalid)
	for _, c := range []struct {
		name     string
		after    time.Duration // when cancel or stop happens
		stop     bool
		min, max time.Duration
	}{
		{"by itself", time.Hour, false, 30 * time.Second, otherReleaseWait},
		{"with the context", 7 * time.Second, false, 7 * time.Second, 7 * time.Second},
		{"with the process", 7 * time.Second, true, 7 * time.Second, 7 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, asked := refusing(true, denial)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stopping := make(chan struct{})
				rt.Stopping = stopping
				end := cancel
				if c.stop {
					end = func() { close(stopping) }
				}
				timer := time.AfterFunc(c.after, end)
				defer timer.Stop()
				took, err := createDockerPod(ctx, rt)
				if err != denial { //nolint:errorlint // the refusal itself, text and all
					t.Errorf("error %v, want the policy's", err)
				}
				if took < c.min || took > c.max || *asked < 2 {
					t.Errorf("%d requests in %s, want it to end within %s to %s", *asked, took, c.min, c.max)
				}
			})
		})
	}
}

func TestOtherRefusalsAreFinal(t *testing.T) {
	ours := policyDenial(testPolicy, otherRelease, metav1.StatusReasonInvalid)
	forbidden := func(text string) error {
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "agent", errors.New(text))
	}
	for name, err := range map[string]error{
		"quota":                     forbidden("exceeded quota: q, requested: pods=1, used: pods=9, limited: pods=9"),
		"rbac":                      forbidden(`User "x" cannot create resource "pods"`),
		"our text without a policy": forbidden(ours.Error()),
		"another policy":            policyDenial("theirs", otherRelease, metav1.StatusReasonInvalid),
		"another rule of ours":      policyDenial(testPolicy, "host namespaces are forbidden", metav1.StatusReasonInvalid),
		"another reason":            policyDenial(testPolicy, otherRelease, metav1.StatusReasonForbidden),
		"not an API error":          errors.New(ours.Error()),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rt, asked := refusing(true, err)
				if took, got := createDockerPod(t.Context(), rt); got != err || took != 0 || *asked != 1 { //nolint:errorlint // as above
					t.Errorf("%d requests in %s: %v", *asked, took, got)
				}
			})
		})
	}
	synctest.Test(t, func(t *testing.T) {
		rt, asked := refusing(true, ours)
		rt.Cfg.Docker.AdmissionPolicy = ""
		if _, err := createDockerPod(t.Context(), rt); err == nil || *asked != 1 {
			t.Errorf("no policy configured: %d requests, %v", *asked, err)
		}
	})
}

// The runtime knows the refusal by the policy's own words.
func TestTheGuardSaysWhatTheRuntimeWaitsFor(t *testing.T) {
	b, err := os.ReadFile("../../deploy/helm/agent-sandbox/templates/docker-guard.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(b), `message: "`+otherRelease+`"`) != 1 {
		t.Errorf("docker-guard.yaml has no rule with the message %q", otherRelease)
	}
}
