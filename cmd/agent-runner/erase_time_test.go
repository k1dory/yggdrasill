package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

func eraseTimes(t *testing.T, pass, command time.Duration) {
	p, c, s := erasePass, eraseCommandTime, eraseStopTime
	erasePass, eraseCommandTime, eraseStopTime = pass, command, 2*time.Second
	t.Cleanup(func() { erasePass, eraseCommandTime, eraseStopTime = p, c, s })
}

func manySessions(n int) (list []model.AgentErasure) {
	for i := range n {
		list = append(list, session(fmt.Sprintf("ses_%020d", i)))
	}
	return list
}

// An agent's command that hangs is ended, gently first, and not run for the agent's other sessions;
// the rest is erased and the run is not held up.
func TestAHungCommandHoldsUpNoRun(t *testing.T) {
	// The command's time is also what the working hermes has to start in, on a busy machine too.
	eraseTimes(t, time.Minute, 5*time.Second)
	hermes := "local-" + strings.Repeat("0f", 32)
	w := newEraseWorld(t, append(manySessions(20), file("uploads/a.txt"), session(hermes))...)
	w.put(t, w.home, ".local/share/opencode/opencode.db", ".hermes/state.db")
	w.put(t, w.ws, "uploads/a.txt")
	dir := filepath.Dir(w.bin)
	mustOK(t, os.WriteFile(filepath.Join(w.bin, "opencode"), []byte("#!/bin/sh\necho hung >> '"+dir+"/log'\ntrap 'echo asked to stop >> \""+dir+"/log\"; exit 1' TERM\nwhile :; do sleep 0.05; done\n"), 0o755))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w.onPoll = func() {
		if len(w.polls) == 2 {
			cancel()
		}
	}
	start := time.Now()
	serveRuns(ctx, w.c)
	if took := time.Since(start); took > 50*time.Second {
		t.Fatalf("two polls took %s", took)
	}
	if got := w.commands(t); strings.Count(got, "hung") != 1 || strings.Count(got, "asked to stop") != 1 || !strings.Contains(got, "hermes sessions delete") {
		t.Fatalf("ran\n%s", got)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.list) != 20 {
		t.Fatalf("%d left, want the 20 of the agent that hangs", len(w.list))
	}
	if slices.Contains(w.polls[0], "erase-files") {
		t.Fatalf("the poll said %q while something is left", w.polls[0])
	}
}

// Many commands that work take several passes, with a poll for a run after each.
func TestManyErasuresLetRunsThrough(t *testing.T) {
	eraseTimes(t, time.Second, 30*time.Second)
	w := newEraseWorld(t, manySessions(12)...)
	w.put(t, w.home, ".local/share/opencode/opencode.db")
	mustOK(t, os.WriteFile(filepath.Join(w.bin, "opencode"), []byte("#!/bin/sh\nsleep 0.15\n"), 0o755))
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	first := -1
	w.onPoll = func() {
		if first < 0 {
			first = len(w.list)
		}
		if len(w.list) == 0 {
			cancel()
		}
	}
	serveRuns(ctx, w.c)
	if first == 0 || first == 12 || len(w.list) != 0 {
		t.Fatalf("%d of 12 left at the first poll, %d in the end", first, len(w.list))
	}
}

// Codex that hangs is not taken for "no such session" when its rollout file is gone already.
func TestAHungCodexIsNotDone(t *testing.T) {
	eraseTimes(t, 10*time.Second, 300*time.Millisecond)
	w := newEraseWorld(t, session(goneID), session(keptID))
	w.put(t, w.home, ".codex/state_5.sqlite")
	mustOK(t, os.WriteFile(filepath.Join(w.bin, "codex"), []byte("#!/bin/sh\nexec sleep 30\n"), 0o755))
	if done, left := w.erase(t); done || left != 2 {
		t.Fatalf("done %v, %d left", done, left)
	}
}
