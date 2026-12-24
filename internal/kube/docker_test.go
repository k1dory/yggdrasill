package kube

import (
	"context"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"agent-sandbox/internal/model"
)

func dockerPod(t *testing.T, d *DockerConfig) *corev1.Pod {
	t.Helper()
	client := fake.NewSimpleClientset()
	rt := &Runtime{Client: client, Cfg: PodConfig{Namespace: "ns", Image: "agent:test", GatewayIP: "10.77.77.1", Docker: d}}
	name, err := rt.CreatePod(context.Background(), &model.Sandbox{ID: "sb_docker", Slug: "dev", Tenant: "acme"})
	if err != nil {
		t.Fatal(err)
	}
	pod, err := client.CoreV1().Pods("ns").Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return pod
}

// The engine is a sidecar with its relaxations in a pod with its own user namespace; the agent
// container keeps the security context it has without one.
func TestDockerRelaxesTheSidecarOnly(t *testing.T) {
	plain := dockerPod(t, nil)
	pod := dockerPod(t, &DockerConfig{Image: "engine:test", SeccompProfile: "p.json", TUNResource: "example.com/tun", Storage: "5Gi"})
	if pod.Spec.HostUsers == nil || *pod.Spec.HostUsers {
		t.Error("a pod with the engine must have its own user namespace")
	}
	if p := pod.Spec.SecurityContext.FSGroupChangePolicy; p == nil || *p != corev1.FSGroupChangeOnRootMismatch {
		t.Error("the files of named volumes would be opened to the group at every start")
	}
	inits := pod.Spec.InitContainers
	d := inits[len(inits)-1]
	if d.Name != "docker" || d.Image != "engine:test" || d.RestartPolicy == nil || *d.RestartPolicy != corev1.ContainerRestartPolicyAlways || d.StartupProbe == nil {
		t.Fatalf("the last init container is not the engine sidecar: %+v", d)
	}
	// Minutes, not seconds: a restart ends every nested container.
	if p := d.LivenessProbe; p == nil || p.Exec == nil || p.PeriodSeconds*p.FailureThreshold < 300 || p.TimeoutSeconds < d.StartupProbe.TimeoutSeconds {
		t.Errorf("liveness probe: %+v", p)
	}
	sc := d.SecurityContext
	if *sc.Privileged || *sc.RunAsUser != 1000 || !slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) ||
		!slices.Equal(sc.Capabilities.Add, []corev1.Capability{"SETUID", "SETGID"}) || *sc.SeccompProfile.LocalhostProfile != "p.json" {
		t.Errorf("sidecar security context: %+v", sc)
	}
	if q := d.Resources.Limits["example.com/tun"]; q.Value() != 1 {
		t.Errorf("tun: %v", d.Resources.Limits)
	}
	a, b := plain.Spec.Containers[0], pod.Spec.Containers[0]
	if a.SecurityContext.String() != b.SecurityContext.String() {
		t.Errorf("the agent's security context changed:\n%s\n%s", a.SecurityContext, b.SecurityContext)
	}
	for _, m := range b.VolumeMounts {
		if m.Name == "docker-private" || m.Name == "docker-data" {
			t.Errorf("the agent container mounts %s", m.Name)
		}
	}
	if !slices.ContainsFunc(b.Env, func(e corev1.EnvVar) bool {
		return e.Name == "DOCKER_HOST" && e.Value == "unix:///docker/docker.sock"
	}) {
		t.Error("DOCKER_HOST missing")
	}
	for _, v := range pod.Spec.Volumes {
		if v.Name == "docker-data" && v.EmptyDir.SizeLimit.String() != "5Gi" {
			t.Errorf("storage limit %v", v.EmptyDir.SizeLimit)
		}
	}
	for _, c := range plain.Spec.InitContainers {
		if c.Name == "docker" {
			t.Error("an engine without agent.docker")
		}
	}
}
