package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

// podman leaves the schedule of health checks to systemd timers, and there is no systemd in the
// pod: a container would stay "starting" for ever, and `depends_on: condition: service_healthy`
// would wait as long. healthChecks keeps the schedule instead; podman still runs each check
// and decides what it means.
type healthChecks struct {
	api   *http.Client
	every time.Duration // how often new containers are looked for
	mu    sync.Mutex
	busy  map[string]bool // containers with a schedule
}

func newHealthChecks(sock string) *healthChecks {
	return &healthChecks{every: time.Second, busy: map[string]bool{},
		api: &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", sock)
		}}}}
}

const (
	apiTimeout   = 10 * time.Second // an answer of a working engine, listing or inspecting
	checkTimeout = 30 * time.Second // a health check that names no timeout, Docker's default
	checkSlack   = 30 * time.Second // what podman may take around a check before it answers
)

// get reads an API answer into out (nil: only the status matters), all of it within limit: an
// engine that hangs must not hold the schedule for ever.
func (h *healthChecks) get(ctx context.Context, limit time.Duration, path string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path, nil)
	if err != nil {
		return err
	}
	resp, err := h.api.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", path, resp.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (h *healthChecks) run(ctx context.Context) {
	for {
		var running []struct{ ID string }
		// Errors here are the engine starting or ending, which serve watches itself.
		if err := h.get(ctx, apiTimeout, "/containers/json", &running); err == nil {
			for _, c := range running {
				h.mu.Lock()
				seen := h.busy[c.ID]
				h.busy[c.ID] = true
				h.mu.Unlock()
				if !seen {
					go func() {
						h.watch(ctx, c.ID)
						h.mu.Lock()
						delete(h.busy, c.ID)
						h.mu.Unlock()
					}()
				}
			}
		}
		if !sleep(ctx, h.every) {
			return
		}
	}
}

type healthState struct {
	State struct {
		Running   bool
		StartedAt time.Time
		Health    *struct{ Status string }
	}
	Config struct {
		Healthcheck *healthConfig
	}
}

type healthConfig struct {
	Test                                          []string
	Interval, Timeout, StartPeriod, StartInterval time.Duration
}

// watch runs one container's checks on their schedule while it runs.
func (h *healthChecks) watch(ctx context.Context, id string) {
	for {
		var s healthState
		if err := h.get(ctx, apiTimeout, "/containers/"+id+"/json", &s); err != nil || !s.State.Running {
			return
		}
		hc := s.Config.Healthcheck
		if hc == nil || len(hc.Test) == 0 || hc.Test[0] == "NONE" {
			// Nothing to run: stay until it stops, so it is not inspected every second.
			if !sleep(ctx, 10*time.Second) {
				return
			}
			continue
		}
		starting := s.State.Health == nil || s.State.Health.Status == "starting"
		if !sleep(ctx, hc.next(starting, time.Since(s.State.StartedAt))) {
			return
		}
		if err := h.get(ctx, hc.limit(), "/v5.0.0/libpod/containers/"+id+"/healthcheck", nil); err != nil && ctx.Err() == nil {
			log.Printf("health check: %v", err)
		}
	}
}

// limit is how long one check may take: podman ends it at its own timeout and reports that.
func (hc *healthConfig) limit() time.Duration {
	if hc.Timeout > 0 {
		return hc.Timeout + checkSlack
	}
	return checkTimeout + checkSlack
}

// next is the time to the next check, with Docker's defaults: every 30 s, or within the start
// period, until the first success, every 5 s.
func (hc *healthConfig) next(starting bool, up time.Duration) time.Duration {
	or := func(d, def time.Duration) time.Duration {
		if d > 0 {
			return d
		}
		return def
	}
	if starting && up < hc.StartPeriod {
		return or(hc.StartInterval, 5*time.Second)
	}
	return or(hc.Interval, 30*time.Second)
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
