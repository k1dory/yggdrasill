package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// onBothStores runs f with a pod whose first run (not a message) is in progress, on each store.
func onBothStores(t *testing.T, input string, f func(t *testing.T, p *round2Pod)) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "postgres"}[pg], func(t *testing.T) {
			s := newStack(t)
			if pg {
				st := reviewPostgres(t)
				s.orch.Store, s.reg.Store = st, st
			}
			p := round2PodOf(t, s)
			p.harness(t, input, "claude-agent-acp", "")
			if r := p.takeRun(t); r.ID != p.runID {
				t.Fatalf("claimed %+v", r)
			}
			f(t, p)
		})
	}
}

// takeRun claims the next run as a runner of this release.
func (p *round2Pod) takeRun(t *testing.T) (r model.Run) {
	t.Helper()
	req, _ := http.NewRequest("GET", p.s.gateway.URL+"/agent/runs/next?wait=300ms", nil)
	for k, v := range p.cert {
		req.Header.Set(k, v)
	}
	req.Header["X-Runner-Can"] = []string{"switch-model", "turn-settings", "recall-input"}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return r
}

func (p *round2Pod) post1(t *testing.T, body fields, kv ...string) (m MessageResponse) {
	t.Helper()
	h := map[string]string{}
	for i := 0; i+1 < len(kv); i += 2 {
		h[kv[i]] = kv[i+1]
	}
	resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", body, h)
	if err := json.Unmarshal(out, &m); resp.StatusCode != 202 || err != nil || !strings.HasPrefix(m.MessageID, "msg_") {
		t.Fatalf("say: %d %s", resp.StatusCode, out)
	}
	return m
}

func (p *round2Pod) message(t *testing.T, id string) (s model.SentMessage) {
	t.Helper()
	_ = json.Unmarshal(p.api(t, "GET", "/messages/"+id, nil, 200), &s)
	return s
}

func (p *round2Pod) state(t *testing.T, id, want string) {
	t.Helper()
	if s := p.message(t, id); s.State != want {
		t.Fatalf("%s is %s, want %s", id, s.State, want)
	}
}

// cancel is DELETE of the message: the status, and the code of a refusal or the state.
func (p *round2Pod) cancel(t *testing.T, id string) string {
	t.Helper()
	resp, out := call(t, "DELETE", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages/"+id, "t0k", nil, nil)
	var e struct{ Code, State string }
	_ = json.Unmarshal(out, &e)
	return strings.TrimSpace(fmt.Sprintf("%d %s%s", resp.StatusCode, e.Code, e.State))
}

func (p *round2Pod) wantCancel(t *testing.T, id, want string) {
	t.Helper()
	if got := p.cancel(t, id); got != want {
		t.Fatalf("cancel: %s, want %s", got, want)
	}
}

// recalls waits for the runner to be asked for a message past after, and is its event id.
func (p *round2Pod) recalls(t *testing.T, after int64) string {
	t.Helper()
	evs, _, _ := p.input(t, fmt.Sprintf("after=%d&wait=5s", after))
	for _, e := range evs {
		if e.Type == model.EventRecall {
			return e.Data
		}
	}
	t.Error("the runner was not asked")
	return "0"
}

func (p *round2Pod) answer(t *testing.T, event string, recalled bool) {
	t.Helper()
	resp, out := call(t, "POST", p.s.gateway.URL+"/agent/runs/"+p.runID+"/input/"+event, "", map[string]bool{"recalled": recalled}, p.headers())
	if resp.StatusCode != 204 {
		t.Errorf("answer: %d %s", resp.StatusCode, out)
	}
}

func TestAMessageIsNamedAndFollowed(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		label := map[string]string{"draft": "d-1", "secret": "label-text"}
		body := fields{"text": "one", "client": label}
		m := p.post1(t, body, "Idempotency-Key", "k")
		if again := p.post1(t, body, "Idempotency-Key", "k"); again.MessageID != m.MessageID {
			t.Fatalf("a repeat is %s, not %s", again.MessageID, m.MessageID)
		}
		resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", fields{"text": "two"}, map[string]string{"Idempotency-Key": "k"})
		if resp.StatusCode != 422 {
			t.Fatalf("another text under the key: %d %s", resp.StatusCode, out)
		}
		if s := p.message(t, m.MessageID); s.State != "waiting" || s.RunID != p.runID || s.Client["draft"] != "d-1" {
			t.Fatalf("%+v", s)
		}
		evs, _, _ := p.input(t, "after=0&wait=1s")
		if len(evs) != 1 || strings.Contains(fmt.Sprint(evs), "label-text") {
			t.Fatalf("the runner got %+v", evs)
		}
		p.state(t, m.MessageID, "waiting") // the runner has it, the agent does not
		p.input(t, "wait=1ms&watch=1")
		call(t, "GET", p.s.gateway.URL+"/agent/runs/"+p.runID+"/input?wait=1ms&watch=1", "", nil, p.headers("X-Run-Input-Taken", fmt.Sprint(evs[0].ID)))
		p.state(t, m.MessageID, "taken")
		p.wantCancel(t, m.MessageID, "409 message_taken")
		found := false
		for _, turn := range p.messages(t) {
			if turn.MessageID == m.MessageID {
				found = turn.ID == evs[0].ID && turn.State == "taken" && turn.Client["secret"] == "label-text"
			}
		}
		if !found {
			t.Fatalf("history %+v", p.messages(t))
		}
		for name, client := range map[string]any{"long": map[string]string{"a": strings.Repeat("x", 2048)}, "a number": map[string]any{"a": 1}, "a NUL": map[string]string{"a": "\x00"}} {
			resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", fields{"text": "x", "client": client}, nil)
			if resp.StatusCode != 400 || strings.Contains(string(out), "xxx") {
				t.Errorf("%s: %d %s", name, resp.StatusCode, out)
			}
		}
		// It goes with the conversation.
		p.finish(t, 204, "X-Run-Last-Input", fmt.Sprint(evs[0].ID))
		p.api(t, "DELETE", "/chats/main/messages", nil, 204)
		p.api(t, "GET", "/messages/"+m.MessageID, nil, 404)
		p.wantCancel(t, m.MessageID, "404 not_found")
	})
}

// Before the runner has a message it is cancelled without it, and never handed out.
func TestCancelBeforeTheRunnerHasTheMessage(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		gone, stays := p.post1(t, fields{"text": "gone"}), p.post1(t, fields{"text": "stays"})
		p.wantCancel(t, gone.MessageID, "200 cancelled")
		p.wantCancel(t, gone.MessageID, "200 cancelled")
		evs, _, _ := p.input(t, "after=0&wait=1s")
		if len(evs) != 1 || evs[0].Data != "stays" {
			t.Fatalf("the runner got %+v", evs)
		}
		if got := p.undelivered(t)["unprocessed"]; !slices.Equal(got, []string{"gone"}) {
			t.Fatalf("the conversation names %q", got)
		}
		p.state(t, stays.MessageID, "waiting")
	})
}

// The runner holds the message: its word decides, also when it comes after the client's answer.
func TestTheRunnerGivesAMessageBack(t *testing.T) {
	for _, recalled := range []bool{true, false} {
		t.Run(fmt.Sprint(recalled), func(t *testing.T) {
			onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
				m := p.post1(t, fields{"text": "one"})
				evs, _, _ := p.input(t, "after=0&wait=1s")
				got := make(chan string)
				go func() { got <- p.cancel(t, m.MessageID) }()
				ev := p.recalls(t, evs[0].ID)
				if ev != fmt.Sprint(evs[0].ID) {
					t.Errorf("asked for %s", ev)
				}
				p.answer(t, ev, recalled)
				want := map[bool]string{true: "200 cancelled", false: "409 message_taken"}[recalled]
				if g := <-got; g != want {
					t.Fatalf("%s, want %s", g, want)
				}
				p.answer(t, ev, !recalled) // late, or again: the outcome stands
				p.wantCancel(t, m.MessageID, want)
			})
		})
	}
}

func TestACancelTheRunnerDoesNotAnswer(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		m := p.post1(t, fields{"text": "one"})
		evs, _, _ := p.input(t, "after=0&wait=1s")
		start := time.Now()
		p.wantCancel(t, m.MessageID, "504 timeout")
		if took := time.Since(start); took < 9*time.Second || took > 15*time.Second {
			t.Fatalf("after %s", took)
		}
		p.state(t, m.MessageID, "waiting")
		p.answer(t, fmt.Sprint(evs[0].ID), true)
		p.wantCancel(t, m.MessageID, "200 cancelled")
	})
}

func TestARunnerThatCannotGiveBack(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	p.claim(t) // a runner of an older release
	held, free := p.post1(t, fields{"text": "held"}), MessageResponse{}
	p.input(t, "after=0&wait=1s")
	free = p.post1(t, fields{"text": "free"})
	p.wantCancel(t, held.MessageID, "409 runner_outdated")
	p.wantCancel(t, free.MessageID, "200 cancelled")
	if evs, _, _ := p.input(t, "after=0&wait=10ms"); len(evs) != 1 || evs[0].Type != model.EventInput {
		t.Fatalf("it got %+v", evs)
	}
	// What is on a harness's stdin is out of reach at once.
	onBothStores(t, "stream-json", func(t *testing.T, p *round2Pod) {
		m := p.post1(t, fields{"text": "x"})
		p.input(t, "after=0&wait=1s")
		p.wantCancel(t, m.MessageID, "409 message_taken")
	})
}

// The run ends while the runner is asked. What its agent never got is cancelled and does not go to the
// next run; what it may have got is refused.
func TestARunEndsDuringACancel(t *testing.T) {
	for _, c := range []struct {
		name, want, state string
		end               func(t *testing.T, p *round2Pod, first, second int64)
	}{
		{"finished before it", "200 cancelled", "cancelled", func(t *testing.T, p *round2Pod, _, _ int64) { p.finish(t, 204, "X-Run-Last-Input", "0") }},
		{"finished past it", "409 message_failed", "failed", func(t *testing.T, p *round2Pod, _, second int64) {
			p.finish(t, 204, "X-Run-Last-Input", fmt.Sprint(second))
		}},
		{"the pod is stopped", "409 message_failed", "failed", func(t *testing.T, p *round2Pod, _, _ int64) { p.api(t, "POST", "/sleep?force=true", nil, 200) }},
		{"the run is cancelled", "409 message_failed", "failed", func(t *testing.T, p *round2Pod, _, _ int64) {
			p.api(t, "POST", "/runs/"+p.runID+"/cancel", nil, 200)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
				m, other := p.post1(t, fields{"text": "one"}), p.post1(t, fields{"text": "two"})
				evs, _, _ := p.input(t, "after=0&wait=1s")
				got := make(chan string)
				go func() { got <- p.cancel(t, m.MessageID) }()
				p.recalls(t, evs[1].ID)
				c.end(t, p, evs[0].ID, evs[1].ID)
				if g := <-got; g != c.want {
					t.Fatalf("%s, want %s", g, c.want)
				}
				p.state(t, m.MessageID, c.state)
				if c.state == "cancelled" {
					next := p.queued(t)
					if next == nil || next.Task != "two" || p.message(t, other.MessageID).RunID != next.ID {
						t.Fatalf("next %+v, the other message %+v", next, p.message(t, other.MessageID))
					}
				}
			})
		})
	}
}

// Messages keep their ids in the run that takes them over, and each can still be cancelled there.
func TestCancelOneOfSeveralCarriedOn(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		var ids []string
		for _, text := range []string{"a\n\nAttached files:\n- /workspace/uploads/a.txt", "b", "c"} {
			ids = append(ids, p.post1(t, fields{"text": text}).MessageID)
		}
		p.finish(t, 204, "X-Run-Last-Input", "0")
		next := p.queued(t)
		for _, id := range ids {
			if s := p.message(t, id); s.RunID != next.ID || s.State != "waiting" {
				t.Fatalf("%+v, next %s", s, next.ID)
			}
		}
		p.wantCancel(t, ids[0], "200 cancelled")
		if r := p.queued(t); r.Task != "b\n\nc" {
			t.Fatalf("left %q", r.Task)
		}
		// Its attachment is still the conversation's, to be erased with it.
		if files, err := p.base.ChatUploads(t.Context(), p.sb.ID, ""); err != nil || len(files) != 1 {
			t.Fatalf("uploads %v %v", files, err)
		}
		r := p.takeRun(t)
		if r.Task != "b\n\nc" {
			t.Fatalf("claimed %q", r.Task)
		}
		p.wantCancel(t, ids[1], "409 message_taken")
		p.state(t, ids[2], "taken")
	})
}

// A message is all its waiting run has to do: the run is cancelled, what was said to it goes on, and the
// session with it.
func TestCancelTheMessageOfAWaitingRun(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		// Another setting makes the next run; what comes later never overtakes it.
		first := p.post1(t, fields{"text": "asks", "permissions": ask()})
		joins := p.post1(t, fields{"text": "asks too", "permissions": ask()})
		last := p.post1(t, fields{"text": "as the open run"})
		if first.Run.ID == p.runID || joins.Run.ID != first.Run.ID || last.Run.ID == p.runID || last.Run.ID == first.Run.ID {
			t.Fatalf("runs %s %s %s", first.Run.ID, joins.Run.ID, last.Run.ID)
		}
		p.wantCancel(t, first.MessageID, "200 cancelled")
		p.end(t, model.Run{ID: p.runID}, "s-1")
		var order []string
		for range 2 {
			r := p.takeRun(t)
			order = append(order, r.Task)
			if r.Session != "s-1" {
				t.Fatalf("%+v lost the session", r)
			}
			p.runID = r.ID
			p.finish(t, 204, "X-Run-Last-Input", "0")
		}
		if want := []string{"asks too", "as the open run"}; !slices.Equal(order, want) {
			t.Fatalf("ran %q, want %q", order, want)
		}
		p.state(t, joins.MessageID, "taken")
	})
}

// A text-mode harness gets several messages as one task.
func TestCancelAMessageOfAJoinedTask(t *testing.T) {
	onBothStores(t, "text", func(t *testing.T, p *round2Pod) {
		a, b, c := p.post1(t, fields{"text": "a"}), p.post1(t, fields{"text": "b"}), p.post1(t, fields{"text": "c"})
		if b.Run.ID != a.Run.ID {
			t.Fatal("not one run")
		}
		p.wantCancel(t, a.MessageID, "200 cancelled")
		if r := p.queued(t); r.Task != "b\n\nc" {
			t.Fatalf("left %q", r.Task)
		}
		p.wantCancel(t, c.MessageID, "200 cancelled")
		p.state(t, b.MessageID, "waiting")
		if turns := p.messages(t); !slices.ContainsFunc(turns, func(m model.Message) bool { return m.Text == "b" && m.MessageID == b.MessageID }) {
			t.Fatalf("history %+v", turns)
		}
		p.wantCancel(t, b.MessageID, "200 cancelled")
		if r := p.queued(t); r != nil {
			t.Fatalf("still queued: %+v", r)
		}
	})
}

func TestAChatHoldsFiftyWaitingMessages(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		var ids []string
		for range model.MaxWaitingMessages {
			ids = append(ids, p.post1(t, fields{"text": "x"}).MessageID)
		}
		over := func() string {
			resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", fields{"text": "x"}, map[string]string{"Idempotency-Key": "over"})
			var e ErrorBody
			_ = json.Unmarshal(out, &e)
			return fmt.Sprintf("%d %s", resp.StatusCode, e.Code)
		}
		if got := over(); got != "429 queue_full" {
			t.Fatal(got)
		}
		if r, _ := p.sayIn(t, p.chat(t, "other"), "x"); r.ID == "" { // another chat has its own
			t.Fatal("no run")
		}
		p.wantCancel(t, ids[0], "200 cancelled")
		if got := over(); got != "202 " {
			t.Fatal(got)
		}
	})
}

// A run a person cancels takes its waiting messages along; one refused by its runner fails them.
func TestMessagesOfACancelledRun(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		m, next := p.post1(t, fields{"text": "waits"}), p.post1(t, fields{"text": "asks", "permissions": ask()})
		p.api(t, "POST", "/runs/"+p.runID+"/cancel", nil, 200)
		p.state(t, m.MessageID, "cancelled")
		if r := p.takeAs(t, "switch-model"); r.ID != "" {
			t.Fatalf("an older runner got %+v", r)
		}
		p.state(t, next.MessageID, "failed")
		p.wantCancel(t, next.MessageID, "409 message_failed")
	})
}

// A cancel races the hand-over to the next run and the claim of that run: it is cancelled and in no
// task, or refused and in the one the runner got.
func TestACancelRacesTheNextRun(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		outcomes := map[string]int{}
		for i := range 25 {
			gone, stays := fmt.Sprintf("gone-%d", i), fmt.Sprintf("stays-%d", i)
			m := p.post1(t, fields{"text": gone})
			p.post1(t, fields{"text": stays})
			got := make(chan string)
			go func() {
				time.Sleep(time.Duration(i*i) * time.Millisecond) // to 576 ms: before, during and after the claim
				got <- p.cancel(t, m.MessageID)
			}()
			p.finish(t, 204, "X-Run-Last-Input", "0")
			r := p.takeRun(t)
			outcome := <-got
			outcomes[outcome]++
			if !strings.Contains(r.Task, stays) || strings.Contains(r.Task, gone) != (outcome == "409 message_taken") || outcome != "409 message_taken" && outcome != "200 cancelled" {
				t.Fatalf("%s, and the run got %q", outcome, r.Task)
			}
			p.state(t, m.MessageID, map[bool]string{true: "taken", false: "cancelled"}[outcome == "409 message_taken"])
			p.runID = r.ID
		}
		t.Log(outcomes)
	})
}
