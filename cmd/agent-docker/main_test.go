package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// stubEngine puts a podman and a docker-buildx on PATH that write what happens to them to a
// file. The service runs until SIGTERM; the network namespace's process until its input ends, or,
// with netnsFails, until it fails by itself.
func stubEngine(t *testing.T, netnsFails bool) (l layout, events func() []string) {
	t.Helper()
	dir := t.TempDir()
	file := filepath.Join(dir, "events")
	netns := "cat >/dev/null; sleep 0.2; echo netns-stopped >>" + file
	if netnsFails {
		netns = "while ! grep -q service-started " + file + "; do sleep 0.02; done; exit 3"
	}
	for name, script := range map[string]string{
		"docker-buildx": "exit 0",
		"podman": `case "$1" in
system) trap 'sleep 0.2; echo service-stopped >>` + file + `; exit 0' TERM; echo service-started >>` + file + `; while :; do sleep 0.02; done ;;
unshare) ` + netns + ` ;;
stop) sleep 0.2; echo "containers-stopped $*" >>` + file + ` ;;
esac`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	at := func(name string) string { return filepath.Join(dir, "engine", name) }
	return layout{run: at("run"), data: at("data"), priv: at("priv"), vols: at("vols"), certs: at("certs"), gw: "192.0.2.1"}, func() []string {
		b, _ := os.ReadFile(file)
		return strings.Split(strings.TrimSpace(string(b)), "\n")
	}
}

const stoppedInOrder = "containers-stopped stop --all --time 8"

// One part of the engine gone takes the sidecar down, and a database in a container must not
// learn it from a SIGKILL.
func TestContainersStopWhenAPartOfTheEngineFails(t *testing.T) {
	l, events := stubEngine(t, true)
	err := serve(context.Background(), l)
	if err == nil || !strings.Contains(err.Error(), "netns ended: exit status 3") {
		t.Errorf("serve: %v, want the part that failed", err)
	}
	if got, want := events(), []string{"service-started", stoppedInOrder, "service-stopped"}; !slices.Equal(got, want) {
		t.Errorf("%q, want %q", got, want)
	}
}

// At the pod's end the containers stop first, and serve waits for the engine's own processes.
func TestTheEngineEndsAfterItsContainers(t *testing.T) {
	l, events := stubEngine(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, l) }()
	for end := time.Now().Add(10 * time.Second); !slices.Contains(events(), "service-started"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the engine did not start")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Errorf("serve: %v", err)
	}
	got := events()
	if len(got) != 4 || got[1] != stoppedInOrder || !slices.Contains(got[2:], "service-stopped") || !slices.Contains(got[2:], "netns-stopped") {
		t.Errorf("%q, want the containers stopped, then the service and the namespace", got)
	}
}
