package httpapi

import (
	"encoding/json"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// A runner of a release that does not say what its harness took: what it was handed waits no more, so a
// long conversation does not fill the queue.
func TestTheQueueUnderARunnerThatDoesNotSayWhatWasTaken(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "postgres"}[pg], func(t *testing.T) {
			s := newStack(t)
			if pg {
				st := reviewPostgres(t)
				s.orch.Store, s.reg.Store = st, st
			}
			p := round2PodOf(t, s)
			p.claude(t)
			p.claim(t)
			first := p.post1(t, fields{"text": "x"}).MessageID
			for range model.MaxWaitingMessages - 1 {
				p.post1(t, fields{"text": "x"})
			}
			p.state(t, first, "waiting")
			p.input(t, "after=0&wait=1s") // handed out, and nothing said of it
			last := p.post1(t, fields{"text": "the 51st"})
			p.state(t, last.MessageID, "waiting")
			p.state(t, first, "taken")
			p.wantChats(t, "handed out", `main working "" 1`)
			for _, m := range p.messages(t) {
				if m.MessageID == first && m.State != "taken" {
					t.Fatalf("the turn says %+v", m)
				}
			}
			p.wantCancel(t, last.MessageID, "200 cancelled")
			p.wantCancel(t, first, "409 runner_outdated")
		})
	}
}

// Cancelling one message of a task leaves every other word of it; when it cannot be told apart, nothing
// changes and the answer does not claim that the agent has it.
func TestCancelTouchesNoOtherTextOfTheTask(t *testing.T) {
	onBothStores(t, "text", func(t *testing.T, p *round2Pod) {
		var r model.Run
		_ = json.Unmarshal(p.api(t, "POST", "/runs", map[string]string{"task": "head"}, 202), &r)
		yes, no := p.post1(t, fields{"text": "yes"}), p.post1(t, fields{"text": "truly\n\nyes, but not now"})
		if yes.Run.ID != r.ID || no.Run.ID != r.ID {
			t.Fatal("not one run")
		}
		p.wantCancel(t, yes.MessageID, "200 cancelled")
		if got := p.queued(t).Task; got != "head\n\ntruly\n\nyes, but not now" {
			t.Fatalf("left %q", got)
		}
		// A replica of an older release adds a message and leaves no record of it.
		if _, err := p.s.orch.Store.AppendQueuedTask(t.Context(), r.ID, "\n\nunknown", nil, nil); err != nil {
			t.Fatal(err)
		}
		task := p.queued(t).Task
		resp, out := call(t, "DELETE", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages/"+no.MessageID, "t0k", nil, nil)
		var e ErrorBody
		_ = json.Unmarshal(out, &e)
		if resp.StatusCode != 409 || e.Code != CodeConflict || !strings.Contains(e.Error, "cancel the run") {
			t.Fatalf("%d %s", resp.StatusCode, out)
		}
		p.state(t, no.MessageID, "waiting")
		if got := p.queued(t).Task; got != task {
			t.Fatalf("the task was %q, is %q", task, got)
		}
	})
}
