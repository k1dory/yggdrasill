package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/catalog"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

const acpHarness = `"harness":{"command":"agent acp","input":"acp"}`

// profiled is a sandbox of alice created from her agent on the environment "coder".
type profiled struct {
	s  *stack
	sb model.Sandbox
}

func (p *profiled) profile(t *testing.T, token, spec string) {
	t.Helper()
	if code, _ := putDoc(t, p.s.platform.URL, token, "environments", "coder", `{"spec":{"image":"stable",`+spec+`}}`); code >= 300 {
		t.Fatalf("environment: %d", code)
	}
}

func allowing(models ...string) string {
	b, _ := json.Marshal(models)
	return acpHarness + `,"model":{"name":"small","allowed":` + string(b) + `}`
}

func newProfiled(t *testing.T, owner, ref string, models ...string) *profiled {
	t.Helper()
	return newProfiledOn(t, nil, owner, ref, models...)
}

// newProfiledOn is newProfiled on another store than memory.
func newProfiledOn(t *testing.T, st store.Store, owner, ref string, models ...string) *profiled {
	t.Helper()
	s := newStack(t)
	if st != nil {
		s.orch.Store, s.reg.Store = st, st
	}
	configStackOn(t, s) // wired as in sandboxd
	p := &profiled{s: s}
	p.profile(t, owner, allowing(models...))
	if code, _ := putDoc(t, p.s.platform.URL, owner, "agents", "coder", `{"spec":{"policy":"backend-dev","environment":"coder@1"}}`); code != 201 {
		t.Fatalf("agent: %d", code)
	}
	resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes", "alice-tok", map[string]any{"name": "s", "owner": "alice", "agent_ref": ref}, nil)
	if err := json.Unmarshal(body, &p.sb); err != nil || resp.StatusCode != 201 {
		t.Fatalf("create: %d %s", resp.StatusCode, body)
	}
	p.sb = waitRunning(t, p.s.platform.URL, "alice-tok", p.sb.ID)
	return p
}

func (p *profiled) do(t *testing.T, method, path string, body any, want int) string {
	t.Helper()
	resp, out := call(t, method, p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+path, "alice-tok", body, nil)
	if resp.StatusCode != want {
		t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, out)
	}
	return string(out)
}

// offers checks that GET /models lists want and that exactly those are taken.
func (p *profiled) offers(t *testing.T, want ...string) {
	t.Helper()
	var c orchestrator.ModelChoice
	_ = json.Unmarshal([]byte(p.do(t, "GET", "/models", nil, 200)), &c)
	if c.Default != "small" || !slices.Equal(c.Models, want) {
		t.Fatalf("offers %+v, want %v", c, want)
	}
	sb, err := p.s.orch.Store.GetSandbox(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"small", "big", "new"} {
		if err := p.s.orch.CheckModel(t.Context(), sb, m); (err == nil) != slices.Contains(want, m) {
			t.Fatalf("%s: %v, want one of %v", m, err, want)
		}
	}
}

func (p *profiled) say(t *testing.T, text, name string) string {
	t.Helper()
	var m struct{ Run model.Run }
	_ = json.Unmarshal([]byte(p.do(t, "POST", "/messages", map[string]string{"text": text, "model": name}, 202)), &m)
	return m.Run.ID
}

func (p *profiled) claim(t *testing.T) (*model.Run, error) {
	t.Helper()
	return p.s.orch.NextRunOf(t.Context(), p.sb.ID, orchestrator.Runner{SwitchesModel: true}, 0)
}

func (p *profiled) launch(t *testing.T, change func(*model.Launch)) {
	t.Helper()
	sb, err := p.s.orch.Store.GetSandbox(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	change(sb.Launch)
	if err := p.s.orch.Store.UpdateSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
}

func TestExistingSandboxFollowsTheListOfItsProfile(t *testing.T) {
	p := newProfiled(t, "alice-tok", "coder", "big")
	p.offers(t, "small", "big")
	p.profile(t, "alice-tok", allowing("big", "new"))
	p.offers(t, "small", "big", "new")
	p.profile(t, "alice-tok", allowing("new"))
	p.offers(t, "small", "new")
	for path, body := range map[string]map[string]string{"/messages": {"text": "x", "model": "big"}, "/runs": {"task": "x", "model": "big"}} {
		if got := p.do(t, "POST", path, body, 400); !strings.Contains(got, "small, new") {
			t.Fatalf("%s: %s", path, got)
		}
	}
	// Resources and the image say nothing of the models.
	p.profile(t, "alice-tok", allowing("big")+`,"resources":{"cpu_limit":"2"}`)
	p.offers(t, "small", "big")
}

// A sandbox from before profiles had a list.
func TestSandboxWithoutAListGetsTheOneOfItsProfile(t *testing.T) {
	p := newProfiled(t, "alice-tok", "coder")
	p.launch(t, func(l *model.Launch) { l.AllowedModels = nil })
	p.offers(t, "small")
	p.profile(t, "alice-tok", allowing("new"))
	p.offers(t, "small", "new")
}

// A profile that changed otherwise adds nothing to an existing sandbox and still takes models off.
func TestChangedProfileOnlyTakesModelsOff(t *testing.T) {
	for name, spec := range map[string]string{
		"harness":         `"harness":{"command":"other acp","input":"acp"},"model":{"name":"small","allowed":[%s]}`,
		"harness setting": `"harness":{"command":"agent acp","input":"acp","mode":"plan"},"model":{"name":"small","allowed":[%s]}`,
		"model":           acpHarness + `,"model":{"name":"other","allowed":[%s]}`,
		"model variables": acpHarness + `,"model":{"name":"small","allowed":[%s],"env":{"ANTHROPIC_BASE_URL":"https://x.example.com"}}`,
		"variables":       acpHarness + `,"model":{"name":"small","allowed":[%s]},"env":{"A":"b"}`,
	} {
		t.Run(name, func(t *testing.T) {
			p := newProfiled(t, "alice-tok", "coder", "big")
			p.profile(t, "alice-tok", fmt.Sprintf(spec, `"new","big"`))
			p.offers(t, "small", "big")
			p.profile(t, "alice-tok", fmt.Sprintf(spec, `"new"`))
			p.offers(t, "small") // nothing in common: the sandbox's own model stays
			if got := p.do(t, "POST", "/messages", map[string]string{"text": "x", "model": "big"}, 400); !strings.Contains(got, "allows: small") {
				t.Fatalf("revoked: %s", got)
			}
			p.do(t, "POST", "/messages", map[string]string{"text": "x", "model": "small"}, 202)
		})
	}
	t.Run("the other model is the profile's own now", func(t *testing.T) {
		p := newProfiled(t, "alice-tok", "coder", "big")
		p.profile(t, "alice-tok", acpHarness+`,"model":{"name":"big","allowed":["new"]}`)
		p.offers(t, "small", "big")
	})
	t.Run("no stored list", func(t *testing.T) {
		p := newProfiled(t, "alice-tok", "coder", "big")
		p.launch(t, func(l *model.Launch) { l.AllowedModels = nil })
		p.profile(t, "alice-tok", `"harness":{"command":"other acp","input":"acp"},"model":{"name":"small","allowed":["big"]}`)
		p.offers(t, "small")
	})
	t.Run("deleted", func(t *testing.T) {
		p := newProfiled(t, "alice-tok", "coder", "big")
		p.profile(t, "alice-tok", allowing("new"))
		if resp, body := call(t, "DELETE", p.s.platform.URL+"/v1/environments/coder", "alice-tok", nil, nil); resp.StatusCode != 204 {
			t.Fatalf("delete: %d %s", resp.StatusCode, body)
		}
		p.offers(t, "small", "big")
	})
}

// The turn in progress goes on; the run waiting for the revoked model is refused where the person
// reads it, and what waits behind it starts.
func TestRevokedModelRunningAndQueued(t *testing.T) {
	for name, r := range map[string]struct{ spec, left string }{
		"alone":          {allowing("new"), "it allows: small, new"},
		"with a harness": {`"harness":{"command":"other acp","input":"acp"},"model":{"name":"small","allowed":["new"]}`, "it allows: small"},
	} {
		t.Run(name+"/memory", func(t *testing.T) { revokeWhileRunningAndQueued(t, nil, r.spec, r.left) })
		t.Run(name+"/postgres", func(t *testing.T) { revokeWhileRunningAndQueued(t, reviewPostgres(t), r.spec, r.left) })
	}
}

func revokeWhileRunningAndQueued(t *testing.T, st store.Store, revocation, left string) {
	t.Helper()
	p := newProfiledOn(t, st, "alice-tok", "coder", "big")
	running := p.say(t, "one", "big")
	if r, err := p.claim(t); err != nil || r.ID != running || r.RequestedModel != "big" {
		t.Fatalf("claim: %+v %v", r, err)
	}
	var queued, after model.Run
	_ = json.Unmarshal([]byte(p.do(t, "POST", "/runs", map[string]string{"task": "two", "model": "big"}, 202)), &queued)
	_ = json.Unmarshal([]byte(p.do(t, "POST", "/runs", map[string]string{"task": "three"}, 202)), &after)
	p.do(t, "POST", "/runs/"+running+"/input", map[string]string{"text": "more"}, 204)

	p.profile(t, "alice-tok", revocation)
	p.do(t, "POST", "/messages", map[string]string{"text": "x", "model": "big"}, 400)
	p.do(t, "POST", "/runs/"+running+"/input", map[string]string{"text": "more"}, 400)
	if r, err := p.s.orch.Store.GetRun(t.Context(), running); err != nil || r.Status != model.RunRunning {
		t.Fatalf("the turn in progress: %+v %v", r, err)
	}
	if err := p.s.orch.FinishRun(t.Context(), p.sb.ID, running, 0, nil); err != nil {
		t.Fatal(err)
	}
	for {
		r, err := p.claim(t)
		if err != nil {
			t.Fatal(err)
		}
		if r.RequestedModel == "big" {
			t.Fatalf("started on the revoked model: %+v", r)
		}
		if r.ID == after.ID {
			break
		}
		if err := p.s.orch.FinishRun(t.Context(), p.sb.ID, r.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
	}
	if r, err := p.s.orch.Store.GetRun(t.Context(), queued.ID); err != nil || r.Status != model.RunFailed {
		t.Fatalf("the queued run: %+v %v", r, err)
	}
	var msgs []model.Message
	_ = json.Unmarshal([]byte(p.do(t, "GET", "/messages", nil, 200)), &msgs)
	if !slices.ContainsFunc(msgs, func(m model.Message) bool {
		return m.RunID == queued.ID && m.Role == model.RoleSystem && strings.Contains(string(m.Data), `"refused"`) && strings.Contains(m.Text, left)
	}) {
		t.Fatalf("the conversation says nothing: %+v", msgs)
	}
}

// Of the environments named "coder", the one the sandbox was created from decides.
func TestAnotherTenantsProfileOfTheSameNameSaysNothing(t *testing.T) {
	t.Run("own", func(t *testing.T) {
		p := newProfiled(t, "alice-tok", "coder", "big")
		p.profile(t, "bob-tok", allowing("new"))
		p.profile(t, "t0k", allowing("new"))
		p.offers(t, "small", "big")
		if resp, _ := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/models", "bob-tok", nil, nil); resp.StatusCode != 403 {
			t.Fatalf("bob reads alice's models: %d", resp.StatusCode)
		}
	})
	t.Run("shared", func(t *testing.T) {
		p := newProfiled(t, "t0k", "shared/coder", "big")
		p.profile(t, "alice-tok", allowing("other"))
		p.offers(t, "small", "big")
		p.profile(t, "t0k", allowing("new"))
		p.offers(t, "small", "new")
	})
}

type unreadable struct{ store.Catalog }

func (unreadable) GetItem(context.Context, string, string, string, int) (*model.CatalogItem, error) {
	return nil, errors.New("connection reset")
}

func TestUnreadableProfileIsAnError(t *testing.T) {
	p := newProfiled(t, "alice-tok", "coder", "big")
	queued := p.say(t, "one", "big")
	read := p.s.orch.Profiles
	p.s.orch.Profiles = &catalog.Service{Store: unreadable{p.s.orch.Store}}
	p.do(t, "GET", "/models", nil, 500)
	p.do(t, "POST", "/runs", map[string]string{"task": "x", "model": "big"}, 500)
	if r, err := p.claim(t); err == nil || errors.Is(err, store.ErrNotFound) {
		t.Fatalf("claim: %+v %v", r, err)
	}
	p.do(t, "POST", "/runs", map[string]string{"task": "no choice of model"}, 202)
	p.s.orch.Profiles = read
	if r, err := p.claim(t); err != nil || r.ID != queued {
		t.Fatalf("once it can be read: %+v %v", r, err)
	}
}
