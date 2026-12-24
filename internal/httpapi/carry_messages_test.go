package httpapi

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// queued is the run waiting in the sandbox, nil when there is none.
func (p *round2Pod) queued(t *testing.T) *model.Run {
	t.Helper()
	runs, err := p.s.orch.Store.ListRuns(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.Status == model.RunQueued {
			return r
		}
	}
	return nil
}

// undelivered is what the conversation says of messages: outcome → the texts it names ("?" when it
// names none).
func (p *round2Pod) undelivered(t *testing.T) map[string][]string {
	t.Helper()
	texts, out := map[int64]string{}, map[string][]string{}
	for _, m := range p.messages(t) {
		texts[m.ID] = m.Text
		var d struct {
			Type, Outcome string
			Messages      []int64
		}
		if m.Role != model.RoleSystem || len(m.Data) == 0 || json.Unmarshal(m.Data, &d) != nil || d.Type != "acp.undelivered" {
			continue
		}
		if len(d.Messages) == 0 {
			out[d.Outcome] = append(out[d.Outcome], "?")
		}
		for _, id := range d.Messages {
			out[d.Outcome] = append(out[d.Outcome], texts[id])
		}
	}
	return out
}

// The pod goes away in the middle of a conversation. "taken" the harness took, as the runner said;
// "handed" was given to the runner, which had no time to say; "waiting" never left the control
// plane. Only the last is sent again, the second is named to the person.
func TestMessagesOutliveThePod(t *testing.T) {
	for name, c := range map[string]struct {
		end    func(t *testing.T, p *round2Pod)
		status model.RunStatus
	}{
		"forced sleep": {func(t *testing.T, p *round2Pod) { p.api(t, "POST", "/sleep?force=true", nil, 200) }, model.RunCancelled},
		"lost pod": {func(t *testing.T, p *round2Pod) {
			p.s.rt.LosePod(p.sb.ID)
			p.s.orch.Reconcile(t.Context())
		}, model.RunFailed},
	} {
		t.Run(name, func(t *testing.T) {
			p := talk(t)
			p.say(t, "taken")
			evs, _, _ := p.input(t, "after=0&wait=1s")
			first := fmt.Sprint(evs[0].ID)
			p.say(t, "handed")
			resp, body := call(t, "GET", p.s.gateway.URL+"/agent/runs/"+p.runID+"/input?wait=1s&after="+first, "", nil, p.headers("X-Run-Input-Taken", first))
			if resp.StatusCode != 200 || !strings.Contains(string(body), "handed") {
				t.Fatalf("input: %d %s", resp.StatusCode, body)
			}
			p.say(t, "waiting")
			c.end(t, p)
			if r := p.run(t); r.Status != c.status {
				t.Fatalf("the run is %s", r.Status)
			}
			next := p.queued(t)
			if next == nil || next.Task != "waiting" || next.ResumeOf != p.runID || next.Mode != model.RunMessage {
				t.Fatalf("next run: %+v", next)
			}
			if got := p.undelivered(t); len(got) != 1 || !slices.Equal(got["unconfirmed"], []string{"handed"}) {
				t.Fatalf("the conversation says %v", got)
			}
			// The next message joins the waiting run and starts the sandbox for it.
			if run, how := p.say(t, "hello?"); run != next.ID || how != "input" {
				t.Fatalf("said to %s as %s", run, how)
			}
			round2WaitFor(t, func() bool {
				sb, err := p.s.orch.Store.GetSandbox(t.Context(), p.sb.ID)
				return err == nil && sb.Status == model.StatusRunning
			})
		})
	}
}

// A person cancels: nothing is sent again, and the conversation tells what was not processed.
func TestCancelledMessagesAreNamedNotSent(t *testing.T) {
	p := talk(t)
	p.say(t, "taken")
	evs, _, _ := p.input(t, "after=0&wait=1s")
	p.say(t, "waiting")
	if code, body := p.post(t, "b1", "working", "X-Run-Input-Taken", fmt.Sprint(evs[0].ID)); code != 200 {
		t.Fatalf("output: %d %s", code, body)
	}
	p.api(t, "POST", "/runs/"+p.runID+"/cancel", nil, 200)
	if r := p.queued(t); r != nil {
		t.Fatalf("sent again after a cancel: %+v", r)
	}
	if got := p.undelivered(t); len(got) != 1 || !slices.Equal(got["unprocessed"], []string{"waiting"}) {
		t.Fatalf("the conversation says %v", got)
	}
	// The dying runner asks once more: it gets the cancel, not the message that was given up.
	if evs, _, _ := p.input(t, fmt.Sprintf("after=%d&wait=1s", evs[0].ID)); len(evs) != 1 || evs[0].Type != model.EventRunCancel {
		t.Fatalf("input after the cancel: %+v", evs)
	}
}

// A run cancelled before it started: its own message was not processed either.
func TestCancelledQueuedMessage(t *testing.T) {
	p := newRound2Pod(t)
	p.s.orch.Cfg.DefaultHarnessInput = "stream-json"
	p.say(t, "and this")
	p.api(t, "POST", "/runs/"+p.runID+"/cancel", nil, 200)
	if got := p.undelivered(t); len(got) != 1 || !slices.Equal(got["unprocessed"], []string{"once", "and this"}) {
		t.Fatalf("the conversation says %v", got)
	}
}

// A runner of an older release does not say what its harness took: what it was handed is not sent
// again, and the conversation says that it is not known; what it was not handed goes on.
func TestOlderRunnerLosesItsPod(t *testing.T) {
	p := talk(t)
	p.say(t, "handed")
	p.input(t, "after=0&wait=1s")
	p.say(t, "waiting")
	p.api(t, "POST", "/sleep?force=true", nil, 200)
	if next := p.queued(t); next == nil || next.Task != "waiting" {
		t.Fatalf("next run: %+v", next)
	}
	if got := p.undelivered(t); len(got) != 1 || !slices.Equal(got["unconfirmed"], []string{"?"}) {
		t.Fatalf("the conversation says %v", got)
	}
}

// A runner that only watches for a cancel is handed no messages: they are certainly not taken.
func TestWatchingRunnerIsHandedNoMessages(t *testing.T) {
	p := talk(t)
	p.say(t, "early")
	if evs, _, _ := p.input(t, "after=0&wait=0s&watch=1"); len(evs) != 0 {
		t.Fatalf("a watch got %+v", evs)
	}
	p.api(t, "POST", "/sleep?force=true", nil, 200)
	if next := p.queued(t); next == nil || next.Task != "early" || len(p.undelivered(t)) != 0 {
		t.Fatalf("next run %+v, the conversation says %v", next, p.undelivered(t))
	}
}

// The harness crashed with a message written to its stdin that it never answered.
func TestCrashedHarnessNamesWhatItMayHaveMissed(t *testing.T) {
	for name, c := range map[string]struct {
		exit int
		want []string
	}{"crash": {1, []string{"written"}}, "clean exit": {0, nil}} {
		t.Run(name, func(t *testing.T) {
			p := talk(t)
			p.say(t, "answered")
			p.say(t, "written")
			evs, _, _ := p.input(t, "after=0&wait=1s")
			p.say(t, "waiting")
			resp, body := call(t, "POST", p.s.gateway.URL+"/agent/runs/"+p.runID+"/finish", "", fmt.Sprintf(`{"exit_code":%d}`, c.exit),
				p.headers("X-Run-Input-Taken", fmt.Sprint(evs[0].ID), "X-Run-Last-Input", fmt.Sprint(evs[1].ID)))
			if resp.StatusCode != 204 {
				t.Fatalf("finish: %d %s", resp.StatusCode, body)
			}
			if got := p.undelivered(t)["unconfirmed"]; !slices.Equal(got, c.want) {
				t.Fatalf("the conversation says %v", got)
			}
			if next := p.queued(t); next == nil || next.Task != "waiting" {
				t.Fatalf("next run: %+v", next)
			}
		})
	}
}

// A forced rollout interrupts the run: the messages it never took come before the run that resumes it.
func TestForcedRolloutCarriesMessages(t *testing.T) {
	p := talk(t)
	p.s.orch.Cfg.Versions = map[string]string{"next": "registry/agent:2"}
	p.say(t, "waiting")
	resp, body := call(t, "POST", p.s.platform.URL+"/v1/rollouts", "t0k", map[string]any{"version": "next", "sandbox": p.sb.ID, "force": true}, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("rollout: %d %s", resp.StatusCode, body)
	}
	runs, err := p.s.orch.Store.ListRuns(t.Context(), p.sb.ID)
	if err != nil || len(runs) != 3 {
		t.Fatalf("runs %+v, %v (%s)", runs, err, body)
	}
	if runs[0].Status != model.RunCancelled || runs[1].Task != "waiting" || runs[1].Mode != model.RunMessage || runs[2].Mode != model.RunResume {
		t.Fatalf("runs %+v", runs)
	}
	if n := len(p.events(t, model.EventRunCancel)); n != 1 {
		t.Fatalf("%d run.cancel", n)
	}
	if got := p.undelivered(t); len(got) != 0 {
		t.Fatalf("the conversation says %v", got)
	}
}

func TestInputTakenHeaderIsChecked(t *testing.T) {
	p := talk(t)
	if code, _ := p.post(t, "b1", "x", "X-Run-Input-Taken", "-1"); code != 400 {
		t.Fatalf("a negative id: %d", code)
	}
}
