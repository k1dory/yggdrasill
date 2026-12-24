package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// asPID1 runs the calling test in a process of its own that adopts orphans, as the runner does
// in the pod (PID 1). It is true in that process, where the test goes on; a subreaper in the
// shared test binary would adopt the orphans of every other test.
func asPID1(t *testing.T) bool {
	t.Helper()
	if _, err := exec.LookPath("setsid"); err != nil {
		t.Skip("no setsid here; a process outside the harness's group cannot be set up")
	}
	if os.Getenv("LEFTOVERS_AS_PID1") == t.Name() {
		const prSetChildSubreaper = 36
		if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0); errno != 0 {
			t.Fatal("subreaper:", errno)
		}
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), "LEFTOVERS_AS_PID1="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return false
}

// leaveBehind is a shell command that starts, through prefix, a process that writes into dir
// without pause, does onTerm on SIGTERM, and holds none of the harness's pipes; it returns once
// the process has written its pid to dir.pid.
func leaveBehind(prefix, dir, onTerm string) string {
	return fmt.Sprintf(`mkdir -p "%[2]s"; %[1]s sh -c 'trap "%[3]s" TERM; echo $$ > "$1.pid"; i=0; while :; do i=$((i+1)); : > "$1/$((i %% 50))"; sleep 0.01; done' sh "%[2]s" </dev/null >/dev/null 2>&1 & while [ ! -s "%[2]s.pid" ]; do sleep 0.01; done; `, prefix, dir, onTerm)
}

func leftPID(t *testing.T, dir string) int {
	t.Helper()
	b, err := os.ReadFile(dir + ".pid")
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

// When a run is over nothing the agent started is alive, whether it stayed in the agent's process
// group and takes a moment to end (Claude Code) or left it for a session of its own (Hermes's
// gateway), and whether it ends on SIGTERM or has to be killed.
func TestNothingOfTheAgentOutlivesTheRun(t *testing.T) {
	if !asPID1(t) {
		return
	}
	for _, mode := range []string{"text", "acp"} {
		for _, left := range []struct{ name, prefix, onTerm string }{
			{"in the group, slow to end", "", "sleep 0.3; exit"},
			{"in a session of its own", "setsid", "exit"},
			{"in a session of its own, ignores SIGTERM", "setsid", ""},
		} {
			t.Run(mode+", "+left.name, func(t *testing.T) {
				_, _, c := setupACP(t, "")
				old := groupKillDelay
				groupKillDelay = time.Second
				defer func() { groupKillDelay = old }()
				dir := filepath.Join(t.TempDir(), "state")
				tail := os.Getenv("HARNESS_CMD") // the fake ACP agent
				if mode == "text" {
					t.Setenv("HARNESS_INPUT", "")
					t.Setenv("ACP_FAKE_AGENT", "")
					t.Setenv("SANDBOX_MCP_SERVERS", "")
					tail = "echo done"
				}
				t.Setenv("HARNESS_CMD", leaveBehind(left.prefix, dir, left.onTerm)+tail)
				if code := runACP(t, c, &model.Run{ID: "run_left", Task: "x"}); code != 0 {
					t.Fatalf("exit code %d", code)
				}
				if pid := leftPID(t, dir); processAlive(pid) {
					t.Fatalf("process %d of the agent is alive after the run", pid)
				}
			})
		}
	}
}

// The same when a person cancels the run: that is not the runner stopping, and nothing cuts the
// wait short.
func TestNothingOfTheAgentOutlivesACancelledRun(t *testing.T) {
	if !asPID1(t) {
		return
	}
	for _, mode := range []string{"text", "acp"} {
		t.Run(mode, func(t *testing.T) {
			setupACP(t, "")
			old := groupKillDelay
			groupKillDelay = time.Second
			defer func() { groupKillDelay = old }()
			dir := filepath.Join(t.TempDir(), "state")
			tail := os.Getenv("HARNESS_CMD")
			if mode == "text" {
				t.Setenv("HARNESS_INPUT", "")
				t.Setenv("ACP_FAKE_AGENT", "")
				t.Setenv("SANDBOX_MCP_SERVERS", "")
				tail = "exec sleep 300"
			}
			t.Setenv("HARNESS_CMD", leaveBehind("setsid", dir, "")+tail)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if _, err := os.Stat(dir + ".pid"); err == nil && strings.HasSuffix(r.URL.Path, "/input") {
					_, _ = w.Write([]byte(`[{"id":1,"type":"run.cancel"}]`))
					return
				}
				time.Sleep(20 * time.Millisecond)
				_, _ = w.Write([]byte("[]"))
			}))
			defer srv.Close()
			runACP(t, &client{base: srv.URL, http: srv.Client()}, &model.Run{ID: "run_left", Task: "x"})
			if pid := leftPID(t, dir); processAlive(pid) {
				t.Fatalf("process %d of the agent is alive after the cancelled run", pid)
			}
		})
	}
}

// A stopping runner waits for what the agent left as well, but keeps the time its output and
// result need: past that the end is awaited on the way out (groupKills).
func TestAStoppingRunnerWaitsForLeftoversWithinItsBudget(t *testing.T) {
	if !asPID1(t) {
		return
	}
	for _, tc := range []struct {
		name, onTerm string
		goneFirst    bool
	}{
		{"ends on SIGTERM", "sleep 0.3; exit", true},
		{"ignores SIGTERM", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortShutdown(t)
			old := groupKillDelay
			groupKillDelay = 5 * time.Second // past the whole budget (4 s)
			defer func() { groupKillDelay = old }()
			dir := filepath.Join(t.TempDir(), "state")
			cmd := exec.Command("/bin/sh", "-c", leaveBehind("setsid", dir, tc.onTerm))
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Run(); err != nil {
				t.Fatal(err)
			}
			pid := leftPID(t, dir)
			ctx, sigterm := context.WithCancel(t.Context())
			sigterm()
			start := time.Now()
			endGroup(ctx, cmd)
			took, alive := time.Since(start), processAlive(pid)
			if alive == tc.goneFirst {
				t.Fatalf("after %s: alive %v", took, alive)
			}
			if limit := shutdownBudget - drainReserve - finishReserve; took > limit+400*time.Millisecond {
				t.Fatalf("held for %s, the budget leaves %s", took, limit)
			}
			groupKills.Wait()
			if processAlive(pid) {
				t.Fatalf("process %d outlived the awaited kill", pid)
			}
		})
	}
}
