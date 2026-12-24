package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

// detached lists the live descendants of the runner outside its own process group. Runs are
// executed one after the other and the runner's own commands do not overlap with the end of a
// harness, so they are what the harness started; an orphan is a child of the runner, PID 1 of
// the pod. What `kubectl exec` starts in the container is not a descendant.
func detached() []int {
	type proc struct {
		ppid, pgrp int
		zombie     bool
	}
	procs := map[int]proc{}
	dirs, _ := filepath.Glob("/proc/[0-9]*")
	for _, d := range dirs {
		pid, _ := strconv.Atoi(filepath.Base(d))
		raw, err := os.ReadFile(filepath.Join(d, "stat"))
		if err != nil {
			continue
		}
		// pid (comm) state ppid pgrp …; the command may hold spaces and parentheses.
		s := string(raw)
		f := strings.Fields(s[strings.LastIndexByte(s, ')')+1:])
		if len(f) < 3 {
			continue
		}
		ppid, _ := strconv.Atoi(f[1])
		pgrp, _ := strconv.Atoi(f[2])
		procs[pid] = proc{ppid, pgrp, f[0] == "Z" || f[0] == "X"}
	}
	self, own := os.Getpid(), syscall.Getpgrp()
	var out []int
	for pid, p := range procs {
		if pid == self || p.pgrp == own || p.zombie {
			continue
		}
		for up, hops := p.ppid, 0; up > 0 && hops < len(procs); up, hops = procs[up].ppid, hops+1 {
			if up == self {
				out = append(out, pid)
				break
			}
		}
	}
	return out
}
