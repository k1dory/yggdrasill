package main

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

// superviseArg makes this binary the supervisor of one service: agent-runner <superviseArg>
// <stop delay> <command>, with the working directory as descriptor 3.
const superviseArg = "supervise-service"

// supervisorMain runs the supervisor, and does not return, when that is what this process is.
func supervisorMain() {
	if len(os.Args) == 4 && os.Args[1] == superviseArg {
		delay, err := time.ParseDuration(os.Args[2])
		if err != nil {
			fmt.Fprintln(os.Stderr, "agent-runner:", err)
			os.Exit(2)
		}
		os.Exit(supervise(delay, os.Args[3]))
	}
}

// supervise runs the command of a service and stays the ancestor of everything it starts: as a
// subreaper it adopts a process whose parent ended, also one in a session of its own. When the
// command ends, or on SIGTERM, all of it is ended, SIGKILL after delay; the result is the command's
// exit code (128 + the signal that ended it).
func supervise(delay time.Duration, command string) int {
	runtime.LockOSThread() // Pdeathsig is about the thread that starts the command
	const setDumpable, setChildSubreaper = 4, 36
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, setChildSubreaper, 1, 0); errno != 0 {
		fmt.Fprintln(os.Stderr, "agent-runner: subreaper:", errno)
		return 126
	}
	// The agent has the same uid: without this it could attach to the supervisor (ptrace) and start
	// processes from inside it.
	if _, _, errno := syscall.RawSyscall(syscall.SYS_PRCTL, setDumpable, 0, 0); errno != 0 {
		fmt.Fprintln(os.Stderr, "agent-runner: dumpable:", errno)
		return 126
	}
	if err := syscall.Fchdir(3); err != nil {
		fmt.Fprintln(os.Stderr, "agent-runner: workdir:", err)
		return 126
	}
	_ = syscall.Close(3)
	stop, child := make(chan os.Signal, 1), make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	signal.Notify(child, syscall.SIGCHLD)
	cmd := exec.Command("/bin/sh", "-lc", command)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "agent-runner: cannot start:", err)
		return 127
	}
	// Every child is collected here, cmd's process as well: cmd.Wait is not called.
	exited, code := false, 128+int(syscall.SIGTERM)
	collect := func() {
		for {
			var ws syscall.WaitStatus
			pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
			if err == syscall.EINTR {
				continue
			}
			if pid <= 0 || err != nil {
				return
			}
			if pid == cmd.Process.Pid {
				exited, code = true, ws.ExitStatus()
				if ws.Signaled() {
					code = 128 + int(ws.Signal())
				}
			}
		}
	}
	for stopping := false; !exited && !stopping; {
		select {
		case <-stop:
			stopping = true
		case <-child:
			collect()
		}
	}
	told := map[int]string{}
	for kill := time.Now().Add(delay); ; time.Sleep(20 * time.Millisecond) {
		collect()
		left := readProcs().under(os.Getpid())
		late := time.Since(kill)
		if len(left) == 0 || late > time.Second { // or stuck in the kernel
			return code
		}
		for pid, start := range left {
			if late > 0 {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			} else if told[pid] != start {
				told[pid] = start
				_ = syscall.Kill(pid, syscall.SIGTERM)
			}
		}
	}
}
