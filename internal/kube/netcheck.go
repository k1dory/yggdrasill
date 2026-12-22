package kube

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// LabelRole value of the probe pod. The chart's NetworkPolicy selects role in (agent, netcheck),
// so the probe stands exactly where an agent would; nothing else treats it as an agent.
const RoleNetcheck = "netcheck"

// ErrPolicyNotEnforced: a pod under the agents' NetworkPolicy reached the Kubernetes API. The
// cluster's network plugin ignores NetworkPolicy, so an agent would have the whole network.
var ErrPolicyNotEnforced = errors.New("NetworkPolicy is not enforced in the agent namespace: a pod under the agents' policy reached the Kubernetes API (the CNI ignores NetworkPolicy; install Calico, Cilium or kube-network-policies)")

// How long a verdict holds: a pass for netcheckPass, a failure is retried after netcheckRetry.
const (
	netcheckPass    = time.Hour
	netcheckRetry   = time.Minute
	netcheckTimeout = 3 * time.Minute
)

type netGate struct {
	mu      sync.Mutex
	checked time.Time
	err     error
}

// probeScript exits 3 when the Kubernetes API answers from under the policy (three tries, after
// a pause that lets the policy engine learn the new pod), 0 when it does not. Whether the gateway
// answers is reported in the termination message only: right after a start the gateway Service
// may have no ready endpoint, and a blocked API is the verdict that matters for safety.
const probeScript = `sleep 3
gw=unreachable; timeout 5 bash -c 'echo > /dev/tcp/$0/443' "$GATEWAY_IP" 2>/dev/null && gw=ok
open=0
for i in 1 2 3; do
  timeout 4 bash -c 'echo > /dev/tcp/$0/$1' "$KUBERNETES_SERVICE_HOST" "$KUBERNETES_SERVICE_PORT" 2>/dev/null && open=$((open+1))
  sleep 1
done
echo "gateway=$gw api_open=$open/3" > /dev/termination-log
[ "$open" = 3 ] && exit 3
exit 0`

// EnsureNetworkPolicy is a no-op unless Cfg.CheckNetworkPolicy (sandboxd sets it on the cluster
// network). Then it runs the probe and caches the verdict: a pass for an hour, a failure for a minute.
func (r *Runtime) EnsureNetworkPolicy(ctx context.Context) error {
	if !r.Cfg.CheckNetworkPolicy {
		return nil
	}
	r.net.mu.Lock()
	defer r.net.mu.Unlock()
	age := time.Since(r.net.checked)
	if !r.net.checked.IsZero() && ((r.net.err == nil && age < netcheckPass) || (r.net.err != nil && age < netcheckRetry)) {
		return r.net.err
	}
	cctx, cancel := context.WithTimeout(ctx, netcheckTimeout)
	defer cancel()
	err := r.CheckNetworkPolicy(cctx)
	if err != nil && !errors.Is(err, ErrPolicyNotEnforced) {
		// The probe could not run (no node, image pull, timeout): no verdict, try again next time.
		return fmt.Errorf("network policy check: %w", err)
	}
	r.net.checked, r.net.err = time.Now(), err
	return err
}

// CheckNetworkPolicy starts a probe pod under the agents' policy in the agent namespace and reads
// its verdict: nil when the Kubernetes API is blocked, ErrPolicyNotEnforced when it answered.
func (r *Runtime) CheckNetworkPolicy(ctx context.Context) error {
	c := r.Cfg
	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	name := "agent-netcheck-" + hex.EncodeToString(suffix)
	pull := corev1.PullPolicy(c.ImagePullPolicy)
	if pull == "" {
		pull = corev1.PullIfNotPresent
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: c.Namespace, Labels: map[string]string{
			LabelRole: RoleNetcheck, "app.kubernetes.io/name": "agent-sandbox", "app.kubernetes.io/component": RoleNetcheck,
		}},
		Spec: corev1.PodSpec{
			ServiceAccountName:            c.ServiceAccount,
			AutomountServiceAccountToken:  ptr.To(false),
			RestartPolicy:                 corev1.RestartPolicyNever,
			ActiveDeadlineSeconds:         ptr.To[int64](120),
			TerminationGracePeriodSeconds: ptr.To[int64](1),
			EnableServiceLinks:            ptr.To(false),
			DNSPolicy:                     corev1.DNSNone,
			DNSConfig:                     &corev1.PodDNSConfig{Nameservers: []string{c.GatewayIP}},
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To[int64](1000),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			Containers: []corev1.Container{{
				Name: "probe", Image: c.Image, ImagePullPolicy: pull,
				Command: []string{"bash", "-c", probeScript},
				Env:     []corev1.EnvVar{{Name: "GATEWAY_IP", Value: c.GatewayIP}},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true),
					Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				},
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
				},
			}},
		},
	}
	if c.Docker != nil {
		pod.Spec.HostUsers = ptr.To(false) // as the agents' pods, which the admission policy requires
	}
	if c.RuntimeClassName != "" {
		pod.Spec.RuntimeClassName = ptr.To(c.RuntimeClassName)
	}
	pods := r.Client.CoreV1().Pods(c.Namespace)
	if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("probe pod: %w", err)
	}
	defer func() {
		dctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = pods.Delete(dctx, name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
	}()
	for {
		p, err := pods.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("probe pod %s: %w", name, err)
		}
		for _, st := range p.Status.ContainerStatuses {
			if t := st.State.Terminated; t != nil {
				switch t.ExitCode {
				case 0:
					return nil
				case 3:
					return fmt.Errorf("%w [%s]", ErrPolicyNotEnforced, t.Message)
				default:
					return fmt.Errorf("probe pod %s exited %d: %s %s", name, t.ExitCode, t.Reason, t.Message)
				}
			}
		}
		if p.Status.Phase == corev1.PodFailed {
			return fmt.Errorf("probe pod %s failed: %s %s", name, p.Status.Reason, p.Status.Message)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("probe pod %s: no verdict: %w", name, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}
