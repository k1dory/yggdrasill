package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"agent-sandbox/internal/model"
)

const (
	serviceLogBytes = 32 << 10 // of a service's output, the end is kept
	serviceLineMax  = 64 << 10 // a longer line is dropped: cut, a secret in it could not be masked
	serviceFailures = 5        // in a row, then the service is given up
)

// serviceTimes are the times of the keeper; tests shorten them.
type serviceTimes struct {
	stop     time.Duration // from SIGTERM to SIGKILL
	listen   time.Duration // for a started command to listen on its port
	loopback time.Duration // for one that listens on a loopback address only to listen on others too
	hold     time.Duration // a connection has to stay open for the port to be answered
	healthy  time.Duration // of running, after which earlier failures no longer count
	pause    time.Duration // before the first new start, doubled with each failure in a row
	look     time.Duration // between two looks at the processes and the port
	logEvery time.Duration // between two reports of output alone
	noAnswer time.Duration // before asking a control plane without services again
}

var productionServiceTimes = serviceTimes{stop: 10 * time.Second, listen: 10 * time.Minute, loopback: 10 * time.Second, hold: 2 * time.Second,
	healthy: 10 * time.Minute, pause: time.Second, look: 500 * time.Millisecond, logEvery: 10 * time.Second, noAnswer: time.Minute}

// serviceKeeper keeps the services of the sandbox running beside the runs. They end with the
// runner, never with a run (detached).
type serviceKeeper struct {
	c       *client
	times   serviceTimes
	running map[string]*keptService
}

// serveServices keeps what the control plane lists running until ctx ends and every service has
// been stopped. Nothing starts before ready: the workspace may still get its checkout.
func serveServices(ctx context.Context, c *client, ready <-chan struct{}) {
	(&serviceKeeper{c: c, times: productionServiceTimes, running: map[string]*keptService{}}).serve(ctx, ready)
}

func (k *serviceKeeper) serve(ctx context.Context, ready <-chan struct{}) {
	defer k.apply(ctx, nil)
	known, said := "", ""
	for ctx.Err() == nil {
		var list model.ServiceList
		code, err := k.c.do(ctx, http.MethodGet, "/agent/services?wait=30s&known="+url.QueryEscape(known), nil, &list)
		if err == nil && code == http.StatusOK && list.Version == "" {
			code, err = http.StatusNotFound, errors.New("the answer is no list of services")
		}
		if err != nil {
			pause := 5 * time.Second
			if code >= 400 && code < 500 {
				// A control plane of an older release does not know the path: runs go on as before.
				// What runs already keeps running.
				pause = k.times.noAnswer
				if said != err.Error() {
					said = err.Error()
					fmt.Fprintln(os.Stderr, "agent-runner: the control plane gives no services, asking again now and then:", err)
				}
			}
			sleepCtx(ctx, pause)
			continue
		}
		if code == http.StatusNoContent {
			continue
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return
		}
		k.apply(ctx, list.Services)
		known, said = list.Version, ""
	}
}

// apply makes want what runs. Everything that goes or changes has ended before anything starts, so
// a new process never meets the old one on its port or in its files.
func (k *serviceKeeper) apply(ctx context.Context, want []model.ServiceSpec) {
	revisions := map[string]int64{}
	for _, w := range want {
		revisions[w.Name] = w.Revision
	}
	var gone []*keptService
	for name, s := range k.running {
		if revisions[name] != s.spec.Revision {
			s.cancel()
			gone = append(gone, s)
			delete(k.running, name)
		}
	}
	for _, s := range gone {
		<-s.done
	}
	for _, w := range want {
		if k.running[w.Name] != nil || ctx.Err() != nil {
			continue
		}
		sctx, cancel := context.WithCancel(ctx)
		s := &keptService{spec: w, c: k.c, times: k.times, cancel: cancel, done: make(chan struct{}), changed: make(chan struct{}, 1)}
		k.running[w.Name] = s
		go func() {
			defer close(s.done)
			go s.report(sctx)
			s.keep(sctx)
		}()
	}
}

// keptService is one revision of a service.
type keptService struct {
	spec    model.ServiceSpec
	c       *client
	times   serviceTimes
	cancel  context.CancelFunc
	done    chan struct{} // its processes are gone
	changed chan struct{} // the state is another one than reported

	mu       sync.Mutex
	state    model.ServiceState
	err      string
	restarts int
	log      []byte
}

// set changes the state the control plane is told, and writes a failure into the log.
func (s *keptService) set(state model.ServiceState, reason string) {
	if reason != "" {
		s.write("[agent-runner] " + reason)
	}
	s.mu.Lock()
	s.state, s.err = state, reason
	s.mu.Unlock()
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *keptService) write(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(append(s.log, line...), '\n')
	if over := len(s.log) - serviceLogBytes; over > 0 {
		s.log = append([]byte(nil), s.log[over:]...)
	}
}

func (s *keptService) snapshot() model.ServiceReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	return model.ServiceReport{Revision: s.spec.Revision, State: s.state, Error: s.err, Restarts: s.restarts, Log: string(s.log)}
}

// report tells the control plane of every change of state at once and of new output now and then,
// until ctx ends. A report that is refused (4xx) is about a service that changed or went.
func (s *keptService) report(ctx context.Context) {
	var sent model.ServiceReport
	tick := time.NewTicker(s.times.logEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.changed:
		case <-tick.C:
		}
		for attempt := 1; ; attempt++ {
			now := s.snapshot()
			if now == sent || now.State == "" {
				break
			}
			body, _ := json.Marshal(now)
			code, err := s.c.do(ctx, http.MethodPost, "/agent/services/"+s.spec.Name+"/status", body, nil)
			if err == nil || code >= 400 && code < 500 {
				sent = now
				break
			}
			if !sleepCtx(ctx, backoff(attempt, time.Second, time.Minute)) {
				return
			}
		}
	}
}

// failure is why a service is not running; final: starting it again would not help.
type failure struct {
	reason string
	final  bool
}

// keep starts the service, and again when it ends, until ctx ends or it is given up.
func (s *keptService) keep(ctx context.Context) {
	s.set(model.ServiceStarting, "")
	for failures := 0; ; {
		began := time.Now()
		f := s.once(ctx)
		if ctx.Err() != nil {
			return
		}
		if time.Since(began) >= s.times.healthy && s.snapshot().State == model.ServiceRunning {
			failures = 0
		}
		failures++
		if f.final || failures >= serviceFailures {
			if !f.final {
				f.reason += fmt.Sprintf(" (given up after %d failures in a row)", failures)
			}
			s.set(model.ServiceFailed, f.reason)
			return
		}
		s.mu.Lock()
		s.restarts++
		s.mu.Unlock()
		s.set(model.ServiceStarting, f.reason)
		if !sleepCtx(ctx, min(s.times.pause<<(failures-1), time.Minute)) {
			return
		}
	}
}

// once runs the service until it ends, fails to listen or ctx ends. Nothing it started is alive
// when it returns.
func (s *keptService) once(ctx context.Context) failure {
	dir, err := openWorkdir(s.spec.Workdir)
	if err != nil {
		return failure{reason: "workdir: " + err.Error()}
	}
	defer dir.Close()
	if listening(s.spec.Port) != listensNowhere {
		return failure{reason: fmt.Sprintf("port %d is taken by another process of the sandbox: stop that one", s.spec.Port)}
	}
	out, in, err := os.Pipe()
	if err != nil {
		return failure{reason: err.Error()}
	}
	cmd, forget, err := startSupervisor(s.spec.Command, filepath.Join(workspaceRoot(), s.spec.Workdir), dir, in, s.times.stop)
	_ = in.Close()
	if err != nil {
		_ = out.Close()
		return failure{reason: "cannot start: " + err.Error()}
	}
	copied, exited := make(chan struct{}), make(chan struct{})
	go func() { defer close(copied); s.copyLog(out) }()
	go func() { _ = cmd.Wait(); close(exited) }()

	held := map[int]string{} // what the supervisor held at the last look
	f := s.watch(ctx, cmd, exited, &held)

	select {
	case <-exited:
	default:
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(s.times.stop + 2*time.Second): // stopped by someone, or its processes are stuck
			held = readProcs().under(cmd.Process.Pid)
			_ = cmd.Process.Kill()
			<-exited
		}
	}
	forget()
	killProcs(held) // nothing, unless the supervisor was killed: then they are the runner's children
	select {
	case <-copied:
	case <-time.After(2 * time.Second):
	}
	_ = out.Close()
	<-copied
	return f
}

// watch follows the started service: running once it listens where the preview reaches it.
func (s *keptService) watch(ctx context.Context, cmd *exec.Cmd, exited <-chan struct{}, held *map[int]string) failure {
	began, running, loopback := time.Now(), false, time.Time{}
	tick := time.NewTicker(s.times.look)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return failure{}
		case <-exited:
			code := cmd.ProcessState.ExitCode()
			if code < 0 {
				return failure{reason: "its supervisor was killed"}
			}
			if code == 0 {
				return failure{reason: "the command ended (exit code 0): a service stays in the foreground"}
			}
			return failure{reason: fmt.Sprintf("the command ended with exit code %d", code)}
		case <-tick.C:
		}
		*held = readProcs().under(cmd.Process.Pid)
		if running {
			continue
		}
		switch listening(s.spec.Port) {
		case listensEverywhere:
			if hangsUp(ctx, s.spec.Port, s.times.hold) {
				break
			}
			running = true
			s.set(model.ServiceRunning, "")
			tick.Reset(4 * s.times.look)
			continue
		case listensOnLoopback:
			if loopback.IsZero() {
				loopback = time.Now()
			}
			if time.Since(loopback) > s.times.loopback {
				return failure{final: true, reason: fmt.Sprintf("it listens on port %d of a loopback address only, where the preview cannot reach it: make it listen on 0.0.0.0", s.spec.Port)}
			}
		}
		if time.Since(began) > s.times.listen {
			return failure{final: true, reason: fmt.Sprintf("it did not answer on port %d within %s", s.spec.Port, s.times.listen)}
		}
	}
}

// openWorkdir opens a directory of the workspace; os.Root refuses a link that leads out of it.
func openWorkdir(rel string) (*os.File, error) {
	ws, err := os.OpenRoot(workspaceRoot())
	if err != nil {
		return nil, err
	}
	defer ws.Close()
	fi, err := ws.Stat(rel) // before the open: opening a fifo would wait
	if err != nil {
		return nil, errors.New(fsError(err))
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a directory", rel)
	}
	return ws.Open(rel)
}

// startSupervisor starts command under a supervisor, which detached knows before it can see it.
// forget ends that, once the supervisor has been waited for.
func startSupervisor(command, workdir string, dir, out *os.File, stop time.Duration) (cmd *exec.Cmd, forget func(), err error) {
	cmd = exec.Command("/proc/self/exe", superviseArg, stop.String(), command)
	cmd.Args[0] = "agent-runner"
	cmd.Env = append(serviceEnv(os.Environ()), "PWD="+workdir)
	cmd.ExtraFiles = []*os.File{dir}
	cmd.Stdout, cmd.Stderr = out, out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	supervisors.Lock()
	defer supervisors.Unlock()
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	pid := cmd.Process.Pid
	supervisors.pids[pid] = readProcs()[pid].start
	return cmd, func() {
		supervisors.Lock()
		defer supervisors.Unlock()
		delete(supervisors.pids, pid)
	}, nil
}

// serviceEnv is the environment of the agent's processes without what configures the runner and
// the harness: where the runner reports to, the harness's commands and files, its instructions.
func serviceEnv(env []string) (out []string) {
	for _, kv := range env {
		name, _, _ := strings.Cut(kv, "=")
		switch name {
		case "API_URL", "REGISTRAR_URL", "SANDBOX_INSTRUCTIONS", "SANDBOX_MCP_SERVERS", "SANDBOX_HARNESS_FILES", "SANDBOX_RESUME_PROMPT", "PWD":
			continue
		}
		if strings.HasPrefix(name, "HARNESS_") && model.PlatformEnv(name) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// killProcs ends processes that lost their supervisor and collects them.
func killProcs(held map[int]string) {
	for end := time.Now().Add(time.Second); len(held) > 0 && time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		all := readProcs()
		for pid, start := range held {
			if p, ok := all[pid]; !ok || p.start != start {
				delete(held, pid)
				continue
			}
			_ = syscall.Kill(pid, syscall.SIGKILL)
			reap(pid)
		}
	}
}

// copyLog keeps the end of the service's output, line by line, the secrets the runner knows masked
// whatever the profile keeps of tool calls (harness.tool_io).
func (s *keptService) copyLog(r io.Reader) {
	var mask toolIO
	var masks time.Time
	in := bufio.NewReader(r)
	var line []byte
	dropped := false
	for {
		part, err := in.ReadSlice('\n')
		if len(line)+len(part) > serviceLineMax {
			line, dropped = nil, true
		} else if !dropped {
			line = append(line, part...)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if dropped {
			line = fmt.Appendf(nil, "[agent-runner] a line of over %d KiB is left out", serviceLineMax>>10)
		}
		if len(line) > 0 {
			if time.Since(masks) > time.Minute { // the pod's token is renewed now and then
				mask, masks = toolIO{mask: masker(append(envSecrets(os.Environ()), podSecrets()...))}, time.Now()
			}
			s.write(mask.text(strings.TrimRight(string(line), "\r\n")))
		}
		if err != nil {
			return
		}
		line, dropped = line[:0], false
	}
}

// hangsUp says whether a connection to the port is closed within hold with nothing said. So does the
// container engine for a published port while nothing in the container listens yet: it is the engine
// that listens in the pod. A server waits for the request.
func hangsUp(ctx context.Context, port int, hold time.Duration) bool {
	c, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return ctx.Err() != nil // else it listens on other addresses only
	}
	defer c.Close()
	defer context.AfterFunc(ctx, func() { _ = c.Close() })()
	_ = c.SetReadDeadline(time.Now().Add(hold))
	_, err = c.Read(make([]byte, 1))
	return err != nil && !errors.Is(err, os.ErrDeadlineExceeded)
}

type listens int

const (
	listensNowhere listens = iota
	listensOnLoopback
	listensEverywhere
)

// listening says whether a TCP port of the pod listens, and on more than loopback addresses.
func listening(port int) listens {
	found := listensNowhere
	suffix := fmt.Sprintf(":%04X", port)
	for _, f := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		for l := range strings.Lines(string(raw)) {
			// sl local_address rem_address st …; 0A is LISTEN, an address its words in host order.
			c := strings.Fields(l)
			if len(c) < 4 || c[3] != "0A" || !strings.HasSuffix(c[1], suffix) {
				continue
			}
			addr := strings.TrimSuffix(c[1], suffix)
			v4 := len(addr) == 8 || strings.HasPrefix(addr, "0000000000000000FFFF0000")
			if v4 && strings.HasSuffix(addr, "7F") || addr == "00000000000000000000000001000000" {
				found = max(found, listensOnLoopback)
			} else {
				found = listensEverywhere
			}
		}
	}
	return found
}
