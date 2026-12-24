package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// service is the platform's side of p's services.
func (p *round2Pod) service(t *testing.T, method, name string, body any, want int) (s model.Service, code string) {
	t.Helper()
	resp, raw := call(t, method, p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/services/"+name, "t0k", body, nil)
	if resp.StatusCode != want {
		t.Fatalf("%s %s %v: %d %s, want %d", method, name, body, resp.StatusCode, raw, want)
	}
	var e ErrorBody
	_ = json.Unmarshal(raw, &s)
	_ = json.Unmarshal(raw, &e)
	return s, e.Code
}

func (p *round2Pod) runnerAsks(t *testing.T, known string, want int) (list model.ServiceList) {
	t.Helper()
	resp, raw := call(t, "GET", p.s.gateway.URL+"/agent/services?wait=10ms&known="+known, "", nil, p.cert)
	if resp.StatusCode != want {
		t.Fatalf("GET /agent/services: %d %s, want %d", resp.StatusCode, raw, want)
	}
	_ = json.Unmarshal(raw, &list)
	return list
}

func (p *round2Pod) runnerSays(t *testing.T, name string, r model.ServiceReport, want int) {
	t.Helper()
	if resp, raw := call(t, "POST", p.s.gateway.URL+"/agent/services/"+name+"/status", "", r, p.cert); resp.StatusCode != want {
		t.Fatalf("report %+v: %d %s, want %d", r, resp.StatusCode, raw, want)
	}
}

func dev(port int) map[string]any {
	return map[string]any{"command": "npm run dev", "workdir": "repo", "port": port}
}

func TestAServiceFromItsDeclarationToItsEnd(t *testing.T) {
	p := newRound2Pod(t)
	empty := p.runnerAsks(t, "", 200)
	if len(empty.Services) != 0 || empty.Version == "" {
		t.Fatalf("%+v", empty)
	}
	p.runnerAsks(t, empty.Version, 204)

	if s, _ := p.service(t, "PUT", "web", dev(3000), 201); s.State != model.ServiceStarting || s.Workdir != "repo" {
		t.Fatalf("%+v", s)
	}
	list := p.runnerAsks(t, empty.Version, 200)
	if len(list.Services) != 1 || list.Services[0].Command != "npm run dev" || list.Services[0].Port != 3000 || list.Services[0].Workdir != "repo" {
		t.Fatalf("%+v", list)
	}
	p.service(t, "PUT", "web", dev(3000), 200)
	p.runnerAsks(t, list.Version, 204) // the same again changes nothing

	rev := list.Services[0].Revision
	p.runnerSays(t, "web", model.ServiceReport{Revision: rev, State: model.ServiceRunning, Log: strings.Repeat("я", 40<<10) + "\x00ready"}, 204)
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceRunning || !strings.HasSuffix(s.Log, "яready") || len(s.Log) > 32<<10 {
		t.Fatalf("%s, a log of %d bytes", s.State, len(s.Log))
	}
	if _, raw := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/services", "t0k", nil, nil); strings.Contains(string(raw), "ready") || !strings.Contains(string(raw), `"running"`) {
		t.Fatalf("the list: %s", raw)
	}
	p.runnerSays(t, "web", model.ServiceReport{Revision: rev, State: "fine"}, 400)
	p.runnerSays(t, "none", model.ServiceReport{Revision: rev, State: model.ServiceRunning}, 404)

	// Another command: what the runner says of the old one no longer counts.
	if s, _ := p.service(t, "PUT", "web", dev(3001), 200); s.State != model.ServiceStarting {
		t.Fatalf("%+v", s)
	}
	p.runnerSays(t, "web", model.ServiceReport{Revision: rev, State: model.ServiceRunning}, 409)
	list = p.runnerAsks(t, list.Version, 200)
	p.runnerSays(t, "web", model.ServiceReport{Revision: list.Services[0].Revision, State: model.ServiceFailed, Error: "exit code 1", Restarts: 4}, 204)
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceFailed || s.Error != "exit code 1" || s.Restarts != 4 {
		t.Fatalf("%+v", s)
	}
	p.service(t, "PUT", "web", dev(3001), 200) // a failed one starts again
	list = p.runnerAsks(t, list.Version, 200)

	p.service(t, "DELETE", "web", nil, 204)
	if left := p.runnerAsks(t, list.Version, 200); len(left.Services) != 0 {
		t.Fatalf("%+v", left)
	}
	p.service(t, "DELETE", "web", nil, 404)
	p.service(t, "GET", "web", nil, 404)
}

func TestServicesThatAreRefused(t *testing.T) {
	p := newRound2Pod(t)
	p.service(t, "PUT", "web", dev(3000), 201)
	for name, body := range map[string]map[string]any{
		"no command":     {"command": " ", "port": 3001},
		"long command":   {"command": strings.Repeat("x", 4097), "port": 3001},
		"NUL":            {"command": "a\x00b", "port": 3001},
		"no port":        {"command": "x"},
		"port 65536":     {"command": "x", "port": 65536},
		"runner's port":  {"command": "x", "port": 4480},
		"out by ..":      {"command": "x", "port": 3001, "workdir": "repo/../../etc"},
		"out by a path":  {"command": "x", "port": 3001, "workdir": "/etc"},
		"a sibling":      {"command": "x", "port": 3001, "workdir": "/workspaces"},
		"out below root": {"command": "x", "port": 3001, "workdir": "/workspace/../etc"},
	} {
		t.Run(name, func(t *testing.T) { p.service(t, "PUT", "api", body, 400) })
	}
	p.service(t, "PUT", "Web", dev(3001), 400)
	p.service(t, "PUT", strings.Repeat("a", 33), dev(3001), 400)
	if s, _ := p.service(t, "PUT", "two", map[string]any{"command": "x", "port": 3002, "workdir": "/workspace/repo/"}, 201); s.Workdir != "repo" {
		t.Fatalf("%+v", s)
	}
	if _, code := p.service(t, "PUT", "api", dev(3000), 409); code != "service_port_taken" {
		t.Fatalf("code %q", code)
	}
	if s, _ := p.service(t, "PUT", "three", map[string]any{"command": "x", "port": 3003}, 201); s.Workdir != "." {
		t.Fatalf("%+v", s)
	}
	if _, code := p.service(t, "PUT", "four", dev(3004), 429); code != "quota_exceeded" {
		t.Fatalf("code %q", code)
	}
}

// Declaring a service wakes no sandbox, and neither the runner's questions nor its reports keep one
// awake. The state of a pod that is gone says nothing of the next one.
func TestServicesNeitherWakeNorHoldASandbox(t *testing.T) {
	p := newRound2Pod(t)
	api := p.s.platform.URL + "/v1/sandboxes/" + p.sb.ID
	before, err := p.s.orch.Get(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	p.service(t, "PUT", "web", dev(3000), 201)
	list := p.runnerAsks(t, "", 200)
	p.runnerSays(t, "web", model.ServiceReport{Revision: list.Services[0].Revision, State: model.ServiceRunning}, 204)
	after, err := p.s.orch.Get(t.Context(), p.sb.ID)
	if err != nil || !after.LastActivity.Equal(before.LastActivity) {
		t.Fatalf("activity moved from %s to %s (%v)", before.LastActivity, after.LastActivity, err)
	}
	if resp, raw := call(t, "POST", api+"/sleep?force=true", "t0k", nil, nil); resp.StatusCode/100 != 2 {
		t.Fatalf("sleep: %d %s", resp.StatusCode, raw)
	}
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceStopped {
		t.Fatalf("%+v", s)
	}
	if s, _ := p.service(t, "PUT", "web", dev(3001), 200); s.State != model.ServiceStopped {
		t.Fatalf("%+v", s)
	}
	if sb, err := p.s.orch.Get(t.Context(), p.sb.ID); err != nil || sb.Status != model.StatusSleeping {
		t.Fatalf("%+v %v", sb, err)
	}
}

// oldInstances: every pod got its certificate long ago.
type oldInstances struct{ store.Store }

func (s oldInstances) ListInstances(ctx context.Context, id string) ([]*model.Instance, error) {
	all, err := s.Store.ListInstances(ctx, id)
	for _, in := range all {
		in.IssuedAt = in.IssuedAt.Add(-time.Hour)
	}
	return all, err
}

// A runner of an older release never asks for services: that is said, not hidden in "starting".
func TestAnOlderRunnerIsSaidToKeepNoServices(t *testing.T) {
	p := newRound2Pod(t)
	if s, _ := p.service(t, "PUT", "web", dev(3000), 201); s.State != model.ServiceStarting {
		t.Fatalf("a fresh pod has its time to ask: %+v", s)
	}
	p.next(t) // it asks for runs, as every release does
	p.s.orch.Store = oldInstances{p.s.orch.Store}
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceFailed || !strings.Contains(s.Error, "older release") {
		t.Fatalf("%+v", s)
	}
	if _, code := p.service(t, "PUT", "api", dev(3001), 409); code != "runner_outdated" {
		t.Fatalf("code %q", code)
	}
	p.runnerAsks(t, "", 200)
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceStarting {
		t.Fatalf("it asked: %+v", s)
	}
	p.service(t, "PUT", "api", dev(3001), 201)
}

// The gateway counts what a sandbox with services sends out only during a run.
func TestEgressActivityIsThatOfRuns(t *testing.T) {
	p := newRound2Pod(t)
	p.service(t, "PUT", "web", dev(3000), 201)
	last := func() time.Time {
		sb, err := p.s.orch.Get(t.Context(), p.sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		return sb.LastActivity
	}
	egress := orchestrator.EgressActivity{Orchestrator: p.s.orch}
	before := last()
	egress.Touch(t.Context(), p.sb.ID)
	if !last().Equal(before) {
		t.Fatal("a service's request is activity")
	}
	if code, run := p.next(t); code != 200 {
		t.Fatal(code, fmt.Sprint(run))
	}
	before = last()
	egress.Touch(t.Context(), p.sb.ID)
	if !last().After(before) {
		t.Fatal("a run's request is no activity")
	}
}
