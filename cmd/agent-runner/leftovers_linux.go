package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// proc is a process as /proc/<pid>/stat has it. A pid with its start (clock ticks since boot) names
// one process for good: a pid alone is used again.
type proc struct {
	ppid, pgrp int
	start      string
	zombie     bool
}

type procs map[int]proc

func readProcs() procs {
	all := procs{}
	dirs, _ := filepath.Glob("/proc/[0-9]*")
	for _, d := range dirs {
		pid, _ := strconv.Atoi(filepath.Base(d))
		raw, err := os.ReadFile(filepath.Join(d, "stat"))
		if err != nil {
			continue
		}
		// pid (comm) state ppid pgrp … starttime (field 22); the command may hold spaces and parentheses.
		s := string(raw)
		f := strings.Fields(s[strings.LastIndexByte(s, ')')+1:])
		if len(f) < 20 {
			continue
		}
		ppid, _ := strconv.Atoi(f[1])
		pgrp, _ := strconv.Atoi(f[2])
		all[pid] = proc{ppid, pgrp, f[19], f[0] == "Z" || f[0] == "X"}
	}
	return all
}

// above calls f with pid's ancestors, the parent first, until it returns true (above is then true)
// or there are no more.
func (all procs) above(pid int, f func(pid int) bool) bool {
	for up, hops := all[pid].ppid, 0; up > 0 && hops < len(all); up, hops = all[up].ppid, hops+1 {
		if f(up) {
			return true
		}
	}
	return false
}

// under lists the live descendants of root with their start.
func (all procs) under(root int) map[int]string {
	out := map[int]string{}
	for pid, p := range all {
		if !p.zombie && all.above(pid, func(up int) bool { return up == root }) {
			out[pid] = p.start
		}
	}
	return out
}

// supervisors are the processes the runner started to hold its services (services_linux.go), pid to
// start. What they hold is found by descent from them and by nothing a process says of itself: a
// process does not choose its parent, so nothing the agent starts gets under one.
var supervisors = struct {
	sync.Mutex
	pids map[int]string
}{pids: map[int]string{}}

// detached lists the live descendants of the runner outside its own process group, the services
// aside. Runs are executed one after the other and the runner's own commands do not overlap with
// the end of a harness, so they are what the harness started; an orphan is a child of the runner,
// PID 1 of the pod. What `kubectl exec` starts in the container is not a descendant.
func detached() []int {
	supervisors.Lock() // none is started, and not yet known as one, during the look
	defer supervisors.Unlock()
	all := readProcs()
	service := func(pid int) bool { start, ok := supervisors.pids[pid]; return ok && all[pid].start == start }
	self, own := os.Getpid(), syscall.Getpgrp()
	var out []int
	for pid := range all.under(self) {
		if all[pid].pgrp != own && !service(pid) && !all.above(pid, service) {
			out = append(out, pid)
		}
	}
	return out
}
