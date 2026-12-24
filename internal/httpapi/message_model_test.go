package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// models gives the sandbox a profile's choice of model and the harness's input mode.
func (p *round2Pod) models(t *testing.T, input, name string, allowed ...string) {
	t.Helper()
	p.s.orch.Cfg.DefaultHarnessInput = input
	sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	sb.Launch = &model.Launch{Model: name, AllowedModels: allowed}
	if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
}

// take claims the next run as a runner that can change the model, or one of an older release.
func (p *round2Pod) take(t *testing.T, switches bool) (r model.Run) {
	t.Helper()
	h := p.headers()
	if switches {
		h["X-Runner-Can"] = "switch-model"
	}
	resp, body := call(t, "GET", p.s.gateway.URL+"/agent/runs/next?wait=300ms", "", nil, h)
	if resp.StatusCode == http.StatusNoContent {
		return r
	}
	if err := json.Unmarshal(body, &r); err != nil || resp.StatusCode != 200 {
		t.Fatalf("claim: %d %s", resp.StatusCode, body)
	}
	return r
}

func (p *round2Pod) sayTo(t *testing.T, text, name string) (runID, delivery string) {
	t.Helper()
	var m struct {
		Run      model.Run `json:"run"`
		Delivery string    `json:"delivery"`
	}
	_ = json.Unmarshal(p.api(t, "POST", "/messages", map[string]string{"text": text, "model": name}, 202), &m)
	return m.Run.ID, m.Delivery
}

// waiting is "model: task" of the queued runs in the order they will run.
func (p *round2Pod) waiting(t *testing.T) (out []string) {
	t.Helper()
	runs, err := p.base.ListRuns(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(runs, func(a, b *model.Run) int { return a.CreatedAt.Compare(b.CreatedAt) })
	for _, r := range runs {
		if r.Status == model.RunQueued {
			out = append(out, r.RequestedModel+": "+r.Task)
		}
	}
	return out
}

func TestTheProfileDecidesWhichModelsMayBeAskedFor(t *testing.T) {
	p := newRound2Pod(t)
	p.models(t, "acp", "small", "big")
	if got := string(p.api(t, "GET", "/models", nil, 200)); !strings.Contains(got, `"default":"small"`) || !strings.Contains(got, `["small","big"]`) {
		t.Fatalf("models: %s", got)
	}
	for _, path := range []string{"/messages", "/runs"} {
		body := map[string]string{"text": "x", "model": "other"}
		if path == "/runs" {
			body = map[string]string{"task": "x", "model": "other"}
		}
		if got := string(p.api(t, "POST", path, body, 400)); !strings.Contains(got, "other") || !strings.Contains(got, "small, big") {
			t.Fatalf("%s: %s", path, got)
		}
	}
	var r model.Run
	_ = json.Unmarshal(p.api(t, "POST", "/runs", map[string]string{"task": "x", "model": "big"}, 202), &r)
	if r.RequestedModel != "big" {
		t.Fatalf("run: %+v", r)
	}
	// The profile's own model may be named, and is the same as none.
	r = model.Run{}
	_ = json.Unmarshal(p.api(t, "POST", "/runs", map[string]string{"task": "x", "model": "small"}, 202), &r)
	if r.RequestedModel != "" {
		t.Fatalf("run on the profile's model: %+v", r)
	}

	// No list: the profile's model alone. No model at all: nothing to ask for.
	p.models(t, "acp", "small")
	p.api(t, "POST", "/messages", map[string]string{"text": "x", "model": "small"}, 202)
	p.api(t, "POST", "/messages", map[string]string{"text": "x", "model": "big"}, 400)
	p.models(t, "acp", "")
	p.api(t, "POST", "/messages", map[string]string{"text": "x", "model": "small"}, 400)
	if got := string(p.api(t, "GET", "/models", nil, 200)); !strings.Contains(got, `"models":[]`) {
		t.Fatalf("models: %s", got)
	}
}

// An open ACP conversation takes a message for another model; the event and the turn carry it.
func TestAnACPConversationTakesMessagesForOtherModels(t *testing.T) {
	p := newRound2Pod(t)
	p.models(t, "acp", "small", "big")
	p.take(t, true)
	for _, m := range [][2]string{{"one", "big"}, {"two", ""}} {
		if run, how := p.sayTo(t, m[0], m[1]); run != p.runID || how != "input" {
			t.Fatalf("%v went to %s as %s", m, run, how)
		}
	}
	evs, _, _ := p.input(t, "after=0&wait=1s")
	if len(evs) != 2 || evs[0].Model != "big" || evs[1].Model != "" {
		t.Fatalf("events %+v", evs)
	}
	var turns []string
	for _, m := range p.messages(t) {
		if m.Role == model.RoleUser {
			turns = append(turns, m.Text+"/"+m.Model)
		}
	}
	if !slices.Equal(turns, []string{"once/", "one/big", "two/"}) {
		t.Fatalf("turns %q", turns)
	}
	// Money: each part is under its own model.
	usage := func(name string, n int) string {
		return fmt.Sprintf(`{"type":"usage","model":%q,"input_tokens":%d,"output_tokens":1}`, name, n)
	}
	if code, body := p.post(t, "u1", usage("small", 10)+"\n"+usage("big", 20)+"\n"+usage("small", 5)); code != 200 {
		t.Fatalf("output: %d %s", code, body)
	}
	r := p.run(t)
	if len(r.UsageByModel) != 2 || r.UsageByModel[0].Model != "small" || r.UsageByModel[0].InputTokens != 15 || r.UsageByModel[1].InputTokens != 20 || r.Usage.InputTokens != 35 {
		t.Fatalf("usage %+v by model %+v", r.Usage, r.UsageByModel)
	}
}

// Everywhere else a message for another model is a run of its own, and what is said later keeps
// its place behind it.
func TestAnotherModelIsTheNextRun(t *testing.T) {
	for name, c := range map[string]struct {
		input    string
		switches bool
		want     []string
	}{
		"stream-json":         {"stream-json", true, []string{"big: one", ": three"}},
		"text":                {"text", true, []string{"big: one\n\ntwo", ": three"}},
		"acp, an old release": {"acp", false, []string{"big: one", ": three"}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newRound2Pod(t)
			p.models(t, c.input, "small", "big")
			p.take(t, c.switches)
			next, how := p.sayTo(t, "one", "big")
			if next == p.runID || how != "resumed" {
				t.Fatalf("one went to %s as %s", next, how)
			}
			if run, _ := p.sayTo(t, "two", "big"); run != next {
				t.Fatalf("two went to %s, want %s", run, next)
			}
			if run, _ := p.sayTo(t, "three", ""); run == next || run == p.runID {
				t.Fatalf("three went to %s", run)
			}
			if got := p.waiting(t); !slices.Equal(got, c.want) {
				t.Fatalf("waiting %q, want %q", got, c.want)
			}
		})
	}
}

// A runner of an older release would answer with the profile's model and say nothing.
func TestAnOldRunnerIsNotGivenARunOnAnotherModel(t *testing.T) {
	p := newRound2Pod(t)
	p.models(t, "acp", "small", "big")
	p.take(t, false)
	refused, _ := p.sayTo(t, "one", "big")
	after, _ := p.sayTo(t, "two", "")
	p.finish(t, 204)
	if r := p.take(t, false); r.ID != after {
		t.Fatalf("claimed %+v, want %s", r, after)
	}
	r, err := p.base.GetRun(t.Context(), refused)
	if err != nil || r.Status != model.RunFailed {
		t.Fatalf("run on another model: %+v %v", r, err)
	}
	var one int64
	for _, m := range p.messages(t) {
		if m.Text == "one" {
			one = m.ID
		}
		if m.RunID == refused && m.Role == model.RoleSystem && strings.Contains(string(m.Data), `"refused"`) {
			if !strings.Contains(string(m.Data), fmt.Sprintf(`"messages":[%d]`, one)) {
				t.Fatalf("it names %s, want %d", m.Data, one)
			}
			return
		}
	}
	t.Fatalf("the conversation says nothing: %+v", p.messages(t))
}

// Messages the agent never took go on in runs on the models they asked for, in order.
func TestCarriedMessagesKeepTheirModels(t *testing.T) {
	p := newRound2Pod(t)
	p.models(t, "acp", "small", "big")
	p.take(t, true)
	p.sayTo(t, "a", "big")
	p.sayTo(t, "b", "big")
	p.sayTo(t, "c", "")
	p.finish(t, 204, "X-Run-Last-Input", "0")
	if got, want := p.waiting(t), []string{"big: a\n\nb", ": c"}; !slices.Equal(got, want) {
		t.Fatalf("waiting %q, want %q", got, want)
	}
	if r := p.take(t, true); r.RequestedModel != "big" {
		t.Fatalf("next run %+v", r)
	}
}
