package kube

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

// DockerConfig adds the container engine (cmd/agent-docker) to agent pods: a sidecar that serves
// the Docker API to the docker CLI, Compose and buildx in the agent container. The agent
// container itself is unchanged; what an engine without privileges needs — a wider seccomp
// profile, an unmasked /proc, /dev/net/tun, setuid newuidmap — is given to the sidecar only, and
// only in a pod with its own user namespace (hostUsers: false). The chart's admission policy
// (templates/docker-guard.yaml) holds sandboxd to exactly this shape.
type DockerConfig struct {
	Image          string
	SeccompProfile string // path under the kubelet's seccomp directory
	TUNResource    string // extended resource that grants /dev/net/tun
	Storage        string // images, layers and build cache; beyond it the pod is evicted
	CPURequest     string
	CPULimit       string
	MemoryRequest  string
	MemoryLimit    string
}

const (
	dockerContainer = "docker"
	dockerRunDir    = "/docker" // the sockets, in both containers
	dockerDataDir   = "/var/lib/agent-docker"
	dockerPrivDir   = "/var/lib/agent-docker-private"
)

// dockerEnv points the agent's docker CLI and buildx at the sidecar.
func dockerEnv() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "DOCKER_HOST", Value: "unix://" + dockerRunDir + "/docker.sock"},
		{Name: "BUILDX_CONFIG", Value: dockerRunDir + "/buildx"},
		{Name: "BUILDX_BUILDER", Value: "sandbox"},
	}
}

// addDocker puts the sidecar into the pod: last of the init containers (it needs the identity
// agent-init writes) and started for the pod's whole life, before the agent.
func addDocker(pod *corev1.Pod, c PodConfig, pull corev1.PullPolicy) {
	d := c.Docker
	pod.Spec.HostUsers = ptr.To(false)
	// Named volumes lie on the workspace volume with the owners and modes their containers gave
	// them. The default policy opens every file to the group again at each start, and Postgres
	// refuses a data directory that is open.
	pod.Spec.SecurityContext.FSGroupChangePolicy = ptr.To(corev1.FSGroupChangeOnRootMismatch)
	run := corev1.VolumeMount{Name: "docker-run", MountPath: dockerRunDir}
	quantities := func(cpu, memory string) corev1.ResourceList {
		rl := corev1.ResourceList{}
		if cpu != "" {
			rl[corev1.ResourceCPU] = resource.MustParse(cpu)
		}
		if memory != "" {
			rl[corev1.ResourceMemory] = resource.MustParse(memory)
		}
		return rl
	}
	limits := quantities(d.CPULimit, d.MemoryLimit)
	limits[corev1.ResourceName(d.TUNResource)] = resource.MustParse("1")
	pod.Spec.InitContainers = append(pod.Spec.InitContainers, corev1.Container{
		Name: dockerContainer, Image: d.Image, ImagePullPolicy: pull,
		Args:          []string{"serve"},
		RestartPolicy: ptr.To(corev1.ContainerRestartPolicyAlways),
		Env:           []corev1.EnvVar{{Name: "GATEWAY_IP", Value: c.GatewayIP}, {Name: "CERT_DIR", Value: "/certs"}},
		VolumeMounts: []corev1.VolumeMount{
			run,
			{Name: "docker-data", MountPath: dockerDataDir},
			{Name: "docker-private", MountPath: dockerPrivDir},
			// Bind mounts of a compose project name the agent's paths.
			{Name: "workspace", MountPath: "/workspace"},
			{Name: "tmp", MountPath: "/tmp"},
			{Name: "certs", MountPath: "/certs", ReadOnly: true},
		},
		StartupProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"agent-docker", "healthy"}}},
			PeriodSeconds: 1, TimeoutSeconds: 6, FailureThreshold: 90,
		},
		// A restart ends every nested container, so only an engine that has not answered for five
		// minutes gets one: a node under load or a long build must not look like a hang.
		LivenessProbe: &corev1.Probe{
			ProbeHandler:  corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"agent-docker", "healthy"}}},
			PeriodSeconds: 30, TimeoutSeconds: 10, FailureThreshold: 10,
		},
		Resources: corev1.ResourceRequirements{Requests: quantities(d.CPURequest, d.MemoryRequest), Limits: limits},
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(false), ReadOnlyRootFilesystem: ptr.To(true),
			RunAsNonRoot: ptr.To(true), RunAsUser: ptr.To[int64](1000), RunAsGroup: ptr.To[int64](1000),
			// newuidmap and newgidmap map the pod's subordinate ids for the nested containers.
			AllowPrivilegeEscalation: ptr.To(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: []corev1.Capability{"SETUID", "SETGID"}},
			ProcMount:                ptr.To(corev1.UnmaskedProcMount),
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To(d.SeccompProfile)},
			AppArmorProfile:          &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
		},
	})
	data := &corev1.EmptyDirVolumeSource{}
	if d.Storage != "" {
		data.SizeLimit = ptr.To(resource.MustParse(d.Storage))
	}
	pod.Spec.Volumes = append(pod.Spec.Volumes,
		corev1.Volume{Name: "docker-run", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		corev1.Volume{Name: "docker-data", VolumeSource: corev1.VolumeSource{EmptyDir: data}},
		corev1.Volume{Name: "docker-private", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
	)
	pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, run)
}
