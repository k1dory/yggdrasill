package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// The test binary is the runner's binary here: its supervisor, and a server for services to run
// (`<binary> test-listen <address>`).
func init() {
	supervisorMain()
	// `test-forward <address>` accepts and hangs up for a while, as an engine's published port does
	// before the container listens.
	if len(os.Args) == 3 && os.Args[1] == "test-forward" {
		l, err := net.Listen("tcp", os.Args[2])
		if err != nil {
			os.Exit(1)
		}
		for start := time.Now(); ; {
			c, err := l.Accept()
			if err == nil && time.Since(start) < time.Second {
				_ = c.Close()
			}
		}
	}
	if len(os.Args) == 3 && os.Args[1] == "test-listen" {
		l, err := net.Listen("tcp", os.Args[2])
		if err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		for {
			_, _ = l.Accept()
		}
	}
}

// servicesPlane is the control plane as the keeper sees it.
type servicesPlane struct {
	t       *testing.T
	mu      sync.Mutex
	version int
	list    []model.ServiceSpec
	reports map[string]model.ServiceReport
	old     bool // knows no services
	asked   int
	stop    func() // ends the runner and waits for the keeper
}

func (p *servicesPlane) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.old {
		p.asked++
		http.Error(w, "no MCP policy host", http.StatusNotFound)
		return
	}
	if r.Method == http.MethodPost {
		var rep model.ServiceReport
		_ = json.NewDecoder(r.Body).Decode(&rep)
		p.reports[strings.Split(r.URL.Path, "/")[3]] = rep
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if version := fmt.Sprint(p.version); r.URL.Query().Get("known") != version {
		_ = json.NewEncoder(w).Encode(model.ServiceList{Version: version, Services: p.list})
		return
	}
	p.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	p.mu.Lock()
	w.WriteHeader(http.StatusNoContent)
}

func (p *servicesPlane) put(list ...model.ServiceSpec) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.version++
	for i := range list {
		list[i].Revision = int64(p.version)
	}
	p.list = list
}

// wait is the report about name once it satisfies ok.
func (p *servicesPlane) wait(name string, ok func(model.ServiceReport) bool) model.ServiceReport {
	p.t.Helper()
	var rep model.ServiceReport
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		p.mu.Lock()
		rep = p.reports[name]
		p.mu.Unlock()
		if ok(rep) {
			return rep
		}
	}
	p.t.Fatalf("%s: the last report is %+v", name, rep)
	return rep
}

func isIn(state model.ServiceState) func(model.ServiceReport) bool {
	return func(r model.ServiceReport) bool { return r.State == state }
}

// startKeeper runs a keeper with short times in a workspace of its own.
func startKeeper(t *testing.T, p *servicesPlane) (workspace string) {
	t.Helper()
	workspace = t.TempDir()
	t.Setenv("SANDBOX_WORKSPACE", workspace)
	p.t, p.reports = t, map[string]model.ServiceReport{}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	done, ready := make(chan struct{}), make(chan struct{})
	close(ready)
	k := &serviceKeeper{c: &client{base: srv.URL, http: srv.Client()}, running: map[string]*keptService{}, times: serviceTimes{
		stop: time.Second, listen: 3 * time.Second, loopback: 300 * time.Millisecond, hold: 100 * time.Millisecond, healthy: time.Minute,
		pause: 10 * time.Millisecond, look: 20 * time.Millisecond, logEvery: 50 * time.Millisecond, noAnswer: 50 * time.Millisecond}}
	go func() { defer close(done); k.serve(ctx, ready) }()
	p.stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(p.stop)
	return workspace
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func listenOn(host string, port int) string {
	return fmt.Sprintf(`exec "%s" test-listen %s:%d`, os.Args[0], host, port)
}

// A run ends everything the agent started and leaves the services alone, with what they put in
// sessions of their own. A process the agent dresses up as a service (the runner's binary, its
// arguments, its environment) is still the agent's.
func TestAServiceOutlivesTheRunAndALookalikeDoesNot(t *testing.T) {
	if !asPID1(t) {
		return
	}
	p := &servicesPlane{}
	ws := startKeeper(t, p)
	port := freePort(t)
	helper, fake, inner := filepath.Join(ws, "helper"), filepath.Join(ws, "fake"), filepath.Join(ws, "inner")
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: `echo $$ > main.pid; ` + leaveBehind("setsid", helper, "") + listenOn("0.0.0.0", port)})
	p.wait("web", isIn(model.ServiceRunning))

	_, _, c := setupACP(t, "")
	old := groupKillDelay
	groupKillDelay = time.Second
	defer func() { groupKillDelay = old }()
	t.Setenv("HARNESS_CMD", fmt.Sprintf(`cd "%s"; setsid sh -c 'echo $$ > "%s.pid"; exec "%s" %s 10s "echo \$\$ > %s.pid; exec sleep 300"' agent-runner 3<. </dev/null >/dev/null 2>&1 & while [ ! -s "%s.pid" ]; do sleep 0.01; done; `,
		ws, fake, os.Args[0], superviseArg, inner, inner)+os.Getenv("HARNESS_CMD"))
	if code := runACP(t, c, &model.Run{ID: "run_fake", Task: "x"}); code != 0 {
		t.Fatalf("exit code %d", code)
	}
	for _, f := range []string{fake, inner} {
		if pid := leftPID(t, f); processAlive(pid) {
			t.Errorf("%s: process %d of the agent is alive after the run", filepath.Base(f), pid)
		}
	}
	for _, f := range []string{filepath.Join(ws, "main"), helper} {
		if pid := leftPID(t, f); !processAlive(pid) {
			t.Errorf("%s: process %d of the service ended with the run", filepath.Base(f), pid)
		}
	}
	if rep := p.wait("web", isIn(model.ServiceRunning)); rep.Restarts != 0 {
		t.Errorf("restarted: %+v", rep)
	}
}

// A changed service starts after everything of the old one is gone, also what left its session and
// ignores SIGTERM; a deleted one is gone, and so is every one once the runner stops.
func TestTheOldProcessesOfAServiceAreGoneBeforeTheNew(t *testing.T) {
	if !asPID1(t) {
		return
	}
	p := &servicesPlane{}
	ws := startKeeper(t, p)
	port := freePort(t)
	helper := filepath.Join(ws, "helper")
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: leaveBehind("setsid", helper, "") + listenOn("0.0.0.0", port)})
	p.wait("web", isIn(model.ServiceRunning))
	first := leftPID(t, helper)
	second := filepath.Join(ws, "second")
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: fmt.Sprintf(`kill -0 %d 2>/dev/null && echo the old one is there; `, first) + leaveBehind("setsid", second, "") + listenOn("0.0.0.0", port)})
	rep := p.wait("web", func(r model.ServiceReport) bool { return r.Revision == 2 && r.State == model.ServiceRunning })
	if strings.Contains(rep.Log, "the old one is there") || processAlive(first) || rep.Restarts != 0 {
		t.Fatalf("the old process met the new one: %+v", rep)
	}
	p.put()
	gone(t, leftPID(t, second))

	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: leaveBehind("setsid", helper+"3", "") + listenOn("0.0.0.0", port)})
	p.wait("web", func(r model.ServiceReport) bool { return r.Revision == 4 && r.State == model.ServiceRunning })
	third := leftPID(t, helper+"3")
	start := time.Now()
	p.stop()
	if took := time.Since(start); processAlive(third) || took > 3*time.Second {
		t.Fatalf("the stopped runner took %s, process alive: %v", took, processAlive(third))
	}
}

func gone(t *testing.T, pid int) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); processAlive(pid); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("process %d is alive", pid)
		}
	}
}

// Whoever kills the supervisor ends the service with all it started; it is then started again.
func TestAKilledSupervisorLeavesNothing(t *testing.T) {
	if !asPID1(t) {
		return
	}
	p := &servicesPlane{}
	ws := startKeeper(t, p)
	port := freePort(t)
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: leaveBehind("setsid", filepath.Join(ws, "helper"), "") + listenOn("0.0.0.0", port)})
	p.wait("web", isIn(model.ServiceRunning))
	helper := leftPID(t, filepath.Join(ws, "helper"))
	time.Sleep(200 * time.Millisecond) // a look at its processes
	supervisors.Lock()
	for pid := range supervisors.pids {
		if fi, err := os.Stat(fmt.Sprintf("/proc/%d/environ", pid)); err == nil && os.Getuid() != 0 && fi.Sys().(*syscall.Stat_t).Uid == uint32(os.Getuid()) {
			t.Error("a process of the same user can attach to the supervisor")
		}
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	supervisors.Unlock()
	gone(t, helper)
	rep := p.wait("web", func(r model.ServiceReport) bool { return r.Restarts == 1 && r.State == model.ServiceRunning })
	if !strings.Contains(rep.Log, "supervisor was killed") {
		t.Fatalf("%+v", rep)
	}
}

// A service that cannot run is given up with the reason, not tried for ever.
func TestAServiceThatCannotRunFails(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	free := freePort(t)
	for _, tc := range []struct {
		name     string
		spec     model.ServiceSpec
		want     string
		restarts int
	}{
		{"exits", model.ServiceSpec{Workdir: ".", Port: free, Command: "echo oops; exit 3"}, "exit code 3 (given up after 5 failures in a row)", 4},
		{"goes to the background", model.ServiceSpec{Workdir: ".", Port: free, Command: "true"}, "stays in the foreground", 4},
		{"port taken", model.ServiceSpec{Workdir: ".", Port: taken.Addr().(*net.TCPAddr).Port, Command: "sleep 300"}, "is taken by another process", 4},
		{"loopback only", model.ServiceSpec{Workdir: ".", Port: free, Command: listenOn("127.0.0.1", free)}, "make it listen on 0.0.0.0", 0},
		{"loopback only, IPv6", model.ServiceSpec{Workdir: ".", Port: free, Command: listenOn("[::1]", free)}, "make it listen on 0.0.0.0", 0},
		{"never listens", model.ServiceSpec{Workdir: ".", Port: free, Command: "sleep 300"}, "did not answer on port", 0},
		{"workdir led out by a link", model.ServiceSpec{Workdir: "out", Port: free, Command: "sleep 300"}, "path escapes the workspace", 4},
		{"no workdir", model.ServiceSpec{Workdir: "none", Port: free, Command: "sleep 300"}, "no such file or directory", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if strings.Contains(tc.name, "IPv6") {
				l, err := net.Listen("tcp", "[::1]:0")
				if err != nil {
					t.Skip("no IPv6 here")
				}
				_ = l.Close()
			}
			p := &servicesPlane{}
			ws := startKeeper(t, p)
			if err := os.Symlink("/", filepath.Join(ws, "out")); err != nil {
				t.Fatal(err)
			}
			tc.spec.Name = "web"
			p.put(tc.spec)
			rep := p.wait("web", isIn(model.ServiceFailed))
			if !strings.Contains(rep.Error, tc.want) || rep.Restarts != tc.restarts || !strings.Contains(rep.Log, tc.want) {
				t.Fatalf("%+v", rep)
			}
		})
	}
}

// A service has the environment of the agent's processes without the runner's own part; its log
// has the secrets the runner knows masked although the profile keeps nothing of tool calls.
func TestTheEnvironmentAndTheLogOfAService(t *testing.T) {
	for name, v := range map[string]string{"API_URL": "x", "REGISTRAR_URL": "x", "HARNESS_CMD": "x", "HARNESS_TOOL_IO": "", "SANDBOX_INSTRUCTIONS": "x",
		"SANDBOX_MCP_SERVERS": "x", "SANDBOX_HARNESS_FILES": "x", "SHOP_API_KEY": "key-0123456789", "COLOUR": "green"} {
		t.Setenv(name, v)
	}
	p := &servicesPlane{}
	ws := startKeeper(t, p)
	if err := os.Mkdir(filepath.Join(ws, "app"), 0o755); err != nil {
		t.Fatal(err)
	}
	port := freePort(t)
	p.put(model.ServiceSpec{Name: "web", Workdir: "app", Port: port, Command: `env; echo "in $(pwd)"; echo "url?k=$SHOP_API_KEY"; head -c 100000 /dev/zero | tr '\0' x; echo; echo last; ` + listenOn("0.0.0.0", port)})
	rep := p.wait("web", func(r model.ServiceReport) bool {
		return r.State == model.ServiceRunning && strings.Contains(r.Log, "last\n")
	})
	for _, want := range []string{"COLOUR=green", "SHOP_API_KEY=" + masked, "url?k=" + masked, "/app\n", "a line of over 64 KiB is left out"} {
		if !strings.Contains(rep.Log, want) {
			t.Errorf("no %q in %s", want, rep.Log)
		}
	}
	for _, bad := range []string{"key-0123456789", "\nAPI_URL=", "\nREGISTRAR_URL=", "\nHARNESS_", "\nSANDBOX_INSTRUCTIONS=", "\nSANDBOX_MCP_SERVERS=", "\nSANDBOX_HARNESS_FILES=", "xxxx"} {
		if strings.Contains("\n"+rep.Log, bad) {
			t.Errorf("%q in the log", bad)
		}
	}
}

// The log is the end of the output, within its size.
func TestTheLogOfAServiceIsItsEnd(t *testing.T) {
	p := &servicesPlane{}
	startKeeper(t, p)
	port := freePort(t)
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: `i=0; while [ $i -lt 5000 ]; do i=$((i+1)); echo "line number $i"; done; ` + listenOn("0.0.0.0", port)})
	rep := p.wait("web", func(r model.ServiceReport) bool { return strings.HasSuffix(r.Log, "line number 5000\n") })
	if len(rep.Log) > serviceLogBytes || len(rep.Log) < serviceLogBytes/2 {
		t.Fatalf("%d bytes", len(rep.Log))
	}
}

// A control plane of an older release has no such path: the runner asks again now and then, and
// takes up the services once it is a current one.
func TestAnOlderControlPlaneGivesNoServices(t *testing.T) {
	p := &servicesPlane{old: true}
	startKeeper(t, p)
	time.Sleep(300 * time.Millisecond)
	port := freePort(t)
	p.mu.Lock()
	if p.asked < 2 || p.asked > 10 {
		t.Errorf("asked %d times", p.asked)
	}
	p.old = false
	p.mu.Unlock()
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: listenOn("0.0.0.0", port)})
	p.wait("web", isIn(model.ServiceRunning))
}

// A published port of a container listens before the container does: the service is running when
// something behind the port keeps a connection.
func TestAForwarderAloneIsNoRunningService(t *testing.T) {
	p := &servicesPlane{}
	startKeeper(t, p)
	port := freePort(t)
	start := time.Now()
	p.put(model.ServiceSpec{Name: "web", Workdir: ".", Port: port, Command: strings.Replace(listenOn("0.0.0.0", port), "test-listen", "test-forward", 1)})
	p.wait("web", isIn(model.ServiceRunning))
	if took := time.Since(start); took < time.Second {
		t.Fatalf("running after %s, while every connection was closed", took)
	}
}
