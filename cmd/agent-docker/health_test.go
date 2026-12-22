package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHealthCheckSchedule(t *testing.T) {
	s := time.Second
	for _, c := range []struct {
		hc       healthConfig
		starting bool
		up, want time.Duration
	}{
		{healthConfig{}, true, 0, 30 * s},
		{healthConfig{Interval: s}, true, 0, s},
		{healthConfig{Interval: 20 * s, StartPeriod: 60 * s}, true, 10 * s, 5 * s},
		{healthConfig{Interval: 20 * s, StartPeriod: 60 * s, StartInterval: s}, true, 10 * s, s},
		{healthConfig{Interval: 20 * s, StartPeriod: 60 * s, StartInterval: s}, false, 10 * s, 20 * s},
		{healthConfig{Interval: 20 * s, StartPeriod: 60 * s, StartInterval: s}, true, 61 * s, 20 * s},
	} {
		if got := c.hc.next(c.starting, c.up); got != c.want {
			t.Errorf("%+v starting=%v up=%s: %s, want %s", c.hc, c.starting, c.up, got, c.want)
		}
	}
}

// A container with a check has it run on its schedule; one without never does.
func TestHealthChecksRunForContainersThatHaveOne(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "hc") // a socket path must stay short
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var checked, wrong atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/containers/json":
			fmt.Fprint(w, `[{"Id":"with"},{"Id":"without"}]`)
		case r.URL.Path == "/containers/with/json":
			fmt.Fprint(w, `{"State":{"Running":true,"Health":{"Status":"starting"}},"Config":{"Healthcheck":{"Test":["CMD","true"],"Interval":5000000}}}`)
		case r.URL.Path == "/containers/without/json":
			fmt.Fprint(w, `{"State":{"Running":true},"Config":{}}`)
		case strings.HasSuffix(r.URL.Path, "/with/healthcheck"):
			checked.Add(1)
			fmt.Fprint(w, `{}`)
		default:
			wrong.Add(1)
		}
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h := newHealthChecks(sock)
	h.every = 5 * time.Millisecond
	go h.run(ctx)
	for checked.Load() < 3 && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
	}
	if checked.Load() < 3 || wrong.Load() != 0 {
		t.Fatalf("%d checks, %d unexpected requests", checked.Load(), wrong.Load())
	}
}
