package main

import (
	"context"
	"os/exec"
	"syscall"
	"time"
)

// endGroup stops whatever the harness left running once it has exited: the rest of its process
// group and what left the group (a daemon in a session of its own, as Hermes's gateway).
// SIGTERM first (a daemon drains on it), SIGKILL after groupKillDelay to what is still there. It
// returns when nothing of it is alive, so the run is not over, and the next one does not start,
// while the last one still writes into the home and the workspace. Only when the runner itself is
// stopping (ctx) is the wait bounded, by what the output and the result need of the shutdown
// budget; the kill is then awaited on the runner's way out (groupKills).
func endGroup(ctx context.Context, cmd *exec.Cmd) {
	gone := make(chan struct{})
	kill := time.Now().Add(groupKillDelay)
	groupKills.Add(1)
	go func() {
		defer groupKills.Done()
		defer close(gone)
		endLeftovers(cmd, kill)
	}()
	late := make(chan struct{})
	defer atShutdown(ctx, drainReserve+finishReserve, func() { close(late) })()
	select {
	case <-gone:
	case <-late:
	}
}

// endLeftovers is endGroup's work: SIGKILL from kill on.
func endLeftovers(cmd *exec.Cmd, kill time.Time) {
	told := map[int]bool{} // the processes outside the group that were sent SIGTERM
	_ = signalGroup(cmd, syscall.SIGTERM)
	for {
		left := detached()
		// In the pod the runner is PID 1: the orphans are its children and nobody else reaps them.
		// A zombie still counts as a member of its group.
		reap(-cmd.Process.Pid)
		for pid := range told {
			reap(pid)
		}
		if len(left) == 0 && signalGroup(cmd, 0) != nil {
			return
		}
		late := time.Since(kill)
		if late > time.Second {
			return // SIGKILL did not end it (a process stuck in the kernel): nothing more to do
		}
		if late > 0 {
			_ = signalGroup(cmd, syscall.SIGKILL)
		}
		for _, pid := range left {
			if late > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			} else if !told[pid] {
				_ = syscall.Kill(pid, syscall.SIGTERM)
			}
			told[pid] = true
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// reap collects the exited children pid names (as wait4: negative is a process group).
func reap(pid int) {
	for {
		var ws syscall.WaitStatus
		if p, err := syscall.Wait4(pid, &ws, syscall.WNOHANG, nil); p <= 0 || err != nil {
			return
		}
	}
}
