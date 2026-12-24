// agent-docker is the container engine next to the agent: a sidecar of the agent pod that gives
// the agent's docker CLI, Compose and buildx something to talk to. It runs, all as uid 1000 and
// without privileges:
//
//   - `podman system service`, which speaks the Docker API on $DOCKER_RUN_DIR/docker.sock;
//   - buildkitd, the builder of `docker build` and `docker compose build`;
//   - the health checks' schedule (health.go), which podman leaves to systemd;
//   - the records that let named volumes outlive the pod (volumes.go);
//   - the relay (relay.go), which carries the nested containers' HTTPS to the gateway under the
//     sandbox's own identity, so the gateway's policy holds for them as it does for the agent;
//   - the OCI runtime wrapper (oci.go), which hands every nested container the relay's root.
//
// The agent container shares three things with it: the sockets' directory, /workspace and /tmp
// (bind mounts name paths the engine must see too). It keeps none of its relaxations.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// relayIP is the relay's address inside the rootless network namespace, where the nested
	// containers' bridges are. Link-local, held by that namespace's loopback: no published port
	// of the pod can collide with it.
	relayIP = "169.254.77.1"
	builder = "sandbox" // the buildx builder's name (BUILDX_BUILDER in the agent container)

	// The end, whatever caused it: containers, then the engine's own processes. Together well
	// within the pod's grace period (30 s by default), part of which the agent container takes.
	stopTime  = 8 * time.Second          // a container's, from SIGTERM to SIGKILL
	stopLimit = stopTime + 5*time.Second // podman's, for stopping all of them
	partTime  = 5 * time.Second          // a process of the engine's, after its containers
	buildTime = partTime - 1*time.Second // buildkitd's, within that of the process around it
)

// layout is where the sidecar keeps its files. Nothing under /run: podman puts a directory of its
// own over it in the rootless network namespace, where buildkitd and the relay live.
type layout struct {
	run   string // sockets and the buildx builder, shared with the agent container
	data  string // images, layers, build cache
	priv  string // the relay's root, never shared
	vols  string // named volumes, on the workspace volume (volume_path in containers.conf)
	certs string // the sandbox's identity, written by agent-init
	gw    string // the gateway's address
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func layoutFromEnv() layout {
	return layout{
		run: env("DOCKER_RUN_DIR", "/docker"), data: env("DOCKER_DATA_DIR", "/var/lib/agent-docker"),
		priv: env("DOCKER_PRIVATE_DIR", "/var/lib/agent-docker-private"), certs: env("CERT_DIR", "/certs"), gw: os.Getenv("GATEWAY_IP"),
		vols: env("DOCKER_VOLUMES_DIR", "/workspace/home/.local/share/agent-docker"),
	}
}

func (l layout) dockerSock() string { return filepath.Join(l.run, "docker.sock") }
func (l layout) buildSock() string  { return filepath.Join(l.run, "buildkitd.sock") }
func (l layout) root() string       { return filepath.Join(l.priv, "ca.crt") }

func main() {
	log.SetFlags(0)
	log.SetPrefix("agent-docker: ")
	// Under a runtime's name this binary is the wrapper podman and buildkitd start.
	if real, ok := runtimes[filepath.Base(os.Args[0])]; ok {
		log.Fatal(wrapRuntime(real, os.Args[1:]))
	}
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	l := layoutFromEnv()
	var err error
	switch cmd {
	case "serve":
		err = serve(ctx, l)
	case "netns": // inside `podman unshare --rootless-netns`
		err = serveNetns(ctx, l, os.Stdin)
	case "healthy":
		err = healthy(ctx, l)
	default:
		err = fmt.Errorf("unknown command %q (serve, healthy)", cmd)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

// serve starts everything and lives as long as all of it does: one part gone ends the process,
// and the kubelet starts the sidecar again. Its containers end with it, so whichever way it
// ends they are stopped in order first, while what is left of the engine still runs.
func serve(ctx context.Context, l layout) error {
	if net.ParseIP(l.gw) == nil {
		return fmt.Errorf("GATEWAY_IP %q is not an address", l.gw)
	}
	// Run state of a previous start of this container (the volumes outlive it): gone, as after a
	// reboot, which is how podman then treats the containers it finds in its storage.
	if old, err := filepath.Glob(filepath.Join(l.priv, "*")); err != nil {
		return err
	} else {
		for _, p := range old {
			if err := os.RemoveAll(p); err != nil {
				return err
			}
		}
	}
	for _, d := range []string{l.run, l.data, l.priv, filepath.Join(l.data, "tmp"), filepath.Join(l.priv, "xdg"), filepath.Join(l.priv, "home")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	for _, p := range []string{l.dockerSock(), l.buildSock()} {
		if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	root, err := newRoot()
	if err != nil {
		return err
	}
	if err := root.write(l.priv); err != nil {
		return err
	}
	if err := writeBuilder(ctx, l); err != nil {
		return err
	}
	_, err = os.Stat(filepath.Join(l.data, "containers")) // podman's storage (graphroot)
	vols := newVolumes(l.vols)
	if err := vols.restore(ctx, errors.Is(err, fs.ErrNotExist)); err != nil {
		return fmt.Errorf("volumes: %w", err)
	}
	// up ends with the signal or with the first part to go; ctx, the engine's, only after the
	// containers have stopped.
	up, down := context.WithCancelCause(ctx)
	defer down(nil)
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	// podman itself pulls from the pod's namespace, not from the containers'.
	registry, err := registryEnv(ctx, down, newRelay(l, root), l)
	if err != nil {
		return err
	}

	if err := writeClientEnv(l, root, registry); err != nil {
		return err
	}
	var parts sync.WaitGroup
	run := func(name string, c *exec.Cmd) {
		c.Stdout, c.Stderr = os.Stderr, os.Stderr
		c.WaitDelay = partTime
		if err := c.Start(); err != nil {
			down(fmt.Errorf("%s: %w", name, err))
			return
		}
		parts.Go(func() { down(fmt.Errorf("%s ended: %v", name, c.Wait())) })
	}
	service := exec.CommandContext(ctx, "podman", "system", "service", "--time=0", "unix://"+l.dockerSock())
	service.Env = append(os.Environ(), registry...)
	service.Cancel = func() error { return service.Process.Signal(syscall.SIGTERM) }
	run("podman", service)
	api := newHealthChecks(l.dockerSock())
	go api.run(ctx)
	go vols.run(ctx, api, 2*time.Second)
	netns := exec.CommandContext(ctx, "podman", "unshare", "--rootless-netns", "agent-docker", "netns")
	// podman keeps a signal to itself and would leave the process inside running: that one ends
	// when its input does.
	hold, err := netns.StdinPipe()
	if err != nil {
		down(err)
	} else {
		netns.Cancel = hold.Close
		run("netns", netns)
	}
	<-up.Done()
	err = context.Cause(up)
	if !errors.Is(err, context.Canceled) {
		log.Printf("%v: stopping the containers", err)
	}
	stopContainers(ctx)
	cancel()
	parts.Wait()
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// stopContainers gives a database the time to close its files. The kubelet signals the sidecar
// after the agent container is gone, with what is left of the pod's grace period.
func stopContainers(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, stopLimit)
	defer cancel()
	c := exec.CommandContext(ctx, "podman", "stop", "--all", "--time", strconv.Itoa(int(stopTime.Seconds())))
	c.Stderr = os.Stderr
	c.WaitDelay = time.Second
	if err := c.Run(); err != nil {
		log.Printf("stopping containers: %v", err)
	}
}

// registryEnv starts the relay as an HTTP proxy on the namespace's loopback and returns the
// environment that sends an engine's own traffic (pulls, pushes) there. The engines resolve
// names with the pod's resolver, which knows the gateway and not the relay; nested containers
// get neither variable.
func registryEnv(ctx context.Context, cancel context.CancelCauseFunc, rl *relay, l layout) ([]string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	go func() { cancel(fmt.Errorf("proxy: %w", rl.serveProxy(ctx, ln))) }()
	proxy := "http://" + ln.Addr().String()
	return []string{"HTTPS_PROXY=" + proxy, "HTTP_PROXY=" + proxy, "NO_PROXY=localhost,127.0.0.1", "SSL_CERT_FILE=" + l.root()}, nil
}

// serveNetns runs in the rootless network namespace: the relay on relayIP and buildkitd, whose
// RUN steps use this namespace as their host network. It ends with its input (serve).
func serveNetns(ctx context.Context, l layout, in io.Reader) error {
	if err := addLoopbackAddress(relayIP); err != nil {
		return err
	}
	root, err := readRoot(l.priv)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	go func() { _, _ = io.Copy(io.Discard, in); cancel(nil) }()
	rl := newRelay(l, root)
	go func() { cancel(fmt.Errorf("relay: %w", rl.serveTransparent(ctx, relayIP))) }()
	registry, err := registryEnv(ctx, cancel, rl, l)
	if err != nil {
		return err
	}
	bk := exec.CommandContext(ctx, "buildkitd", "--config", "/etc/buildkit/buildkitd.toml",
		"--root", filepath.Join(l.data, "buildkit"), "--addr", "unix://"+l.buildSock())
	bk.Env = append(os.Environ(), registry...)
	bk.Stdout, bk.Stderr = os.Stderr, os.Stderr
	bk.Cancel = func() error { return bk.Process.Signal(syscall.SIGTERM) }
	bk.WaitDelay = buildTime
	if err := bk.Start(); err != nil {
		return err
	}
	cancel(fmt.Errorf("buildkitd ended: %v", bk.Wait())) // the first cause stays
	return context.Cause(ctx)
}

// writeClientEnv hands the docker command in the agent container the same way out
// (images/agent/docker.sh reads it): for a build the CLI fetches the registry's token itself.
func writeClientEnv(l layout, r *root, registry []string) error {
	ca := filepath.Join(l.run, "ca.crt")
	if err := os.WriteFile(ca, r.pem(), 0o644); err != nil {
		return err
	}
	var b strings.Builder
	for _, kv := range registry {
		if name, _, _ := strings.Cut(kv, "="); name == "SSL_CERT_FILE" {
			kv = name + "=" + ca
		}
		fmt.Fprintf(&b, "export %s\n", kv)
	}
	return os.WriteFile(filepath.Join(l.run, "client.env"), []byte(b.String()), 0o644)
}

// writeBuilder records buildkitd as the buildx builder the agent's CLI uses (BUILDX_CONFIG
// names this directory, BUILDX_BUILDER the builder).
func writeBuilder(ctx context.Context, l layout) error {
	dir := filepath.Join(l.run, "buildx")
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	c := exec.CommandContext(ctx, "docker-buildx", "create", "--name", builder, "--driver", "remote", "--driver-opt", "default-load=true", "unix://"+l.buildSock())
	c.Env = append(os.Environ(), "BUILDX_CONFIG="+dir)
	if out, err := c.CombinedOutput(); err != nil {
		return fmt.Errorf("buildx builder: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// healthy: the Docker API answers and buildkitd accepts connections. The kubelet's startup
// probe, after which the agent container starts, and its liveness probe. It asks for nothing
// that waits for the engine's locks: a long pull or build is not a hung engine.
func healthy(ctx context.Context, l layout) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	dial := func(ctx context.Context, sock string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", sock)
	}
	c := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx, l.dockerSock()) }}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/_ping", nil)
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("docker API: %s", resp.Status)
	}
	bk, err := dial(ctx, l.buildSock())
	if err != nil {
		return err
	}
	return bk.Close()
}
