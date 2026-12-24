package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// talk is a claimed run of a stream-json sandbox, as a conversation in progress.
func talk(t *testing.T) *round2Pod {
	t.Helper()
	p := newRound2Pod(t)
	p.s.orch.Cfg.DefaultHarnessInput = "stream-json"
	if code, run := p.next(t); code != 200 || run["id"] != p.runID {
		t.Fatalf("claim: %d %v", code, run)
	}
	return p
}

func (p *round2Pod) api(t *testing.T, method, path string, body any, want int) []byte {
	t.Helper()
	resp, out := call(t, method, p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+path, "t0k", body, nil)
	if resp.StatusCode != want {
		t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, out)
	}
	return out
}

func (p *round2Pod) say(t *testing.T, text string) (runID, delivery string) {
	t.Helper()
	var m struct {
		Run      model.Run `json:"run"`
		Delivery string    `json:"delivery"`
	}
	if err := json.Unmarshal(p.api(t, "POST", "/messages", map[string]string{"text": text}, 202), &m); err != nil {
		t.Fatal(err)
	}
	return m.Run.ID, m.Delivery
}

func (p *round2Pod) input(t *testing.T, query string) (evs []model.Event, h http.Header, took time.Duration) {
	t.Helper()
	start := time.Now()
	resp, body := call(t, "GET", p.s.gateway.URL+"/agent/runs/"+p.runID+"/input?"+query, "", nil, p.headers())
	if resp.StatusCode != 200 {
		t.Fatalf("input: %d %s", resp.StatusCode, body)
	}
	_ = json.Unmarshal(body, &evs)
	return evs, resp.Header, time.Since(start)
}

func (p *round2Pod) finish(t *testing.T, want int, kv ...string) {
	t.Helper()
	resp, body := call(t, "POST", p.s.gateway.URL+"/agent/runs/"+p.runID+"/finish", "", `{"exit_code":0}`, p.headers(kv...))
	if resp.StatusCode != want {
		t.Fatalf("finish: %d %s", resp.StatusCode, body)
	}
}

func (p *round2Pod) messages(t *testing.T) (msgs []model.Message) {
	t.Helper()
	if err := json.Unmarshal(p.api(t, "GET", "/messages", nil, 200), &msgs); err != nil {
		t.Fatal(err)
	}
	return msgs
}

// The runner closed the conversation by itself (the idle period): what was accepted until the
// finish becomes the next run, once, however often the finish is repeated, and the history shows
// what the person said once.
func TestMessagesTheHarnessNeverTookBecomeTheNextRun(t *testing.T) {
	p := talk(t)
	p.say(t, "taken")
	evs, _, _ := p.input(t, "after=0&wait=1s")
	if len(evs) != 1 {
		t.Fatalf("input %+v", evs)
	}
	for _, text := range []string{"late one\n\nAttached files:\n- /workspace/a.txt", "late two\n\nAttached files:\n- /workspace/b.txt"} {
		if run, how := p.say(t, text); run != p.runID || how != "input" {
			t.Fatalf("said to %s as %s", run, how)
		}
	}
	last := fmt.Sprint(evs[0].ID)
	p.finish(t, 204, "X-Run-Last-Input", last)
	p.finish(t, 204, "X-Run-Last-Input", last) // its acknowledgement was lost
	code, run := p.next(t)
	if want := "late one\n\nlate two\n\nAttached files:\n- /workspace/a.txt\n- /workspace/b.txt"; code != 200 || run["task"] != want || run["resume_of"] != p.runID || run["mode"] != "message" {
		t.Fatalf("next run: %d %v", code, run)
	}
	next := run["id"].(string)
	users, system := map[string]int{}, ""
	for _, m := range p.messages(t) {
		if m.Role == model.RoleUser {
			users[strings.SplitN(m.Text, "\n", 2)[0]]++
		} else if m.RunID == next {
			system += m.Text
		}
	}
	if users["taken"] != 1 || users["late one"] != 1 || users["late two"] != 1 || !strings.Contains(system, p.runID) {
		t.Fatalf("history: %v, the new run says %q", users, system)
	}
	p.runID = next
	p.finish(t, 204, "X-Run-Last-Input", "0")
	if code, run := p.next(t); code != 204 {
		t.Fatalf("delivered twice: %v", run)
	}
}

// After the close command the message goes to a new run at once: right for a runner of an older
// release too, which drops it and says nothing.
func TestMessageAfterTheCloseCommandIsANewRun(t *testing.T) {
	p := talk(t)
	p.api(t, "POST", "/messages/close", nil, 200)
	first, how := p.say(t, "after the close")
	if first == p.runID || how != "resumed" {
		t.Fatalf("said to %s as %s: the closed run never reads it", first, how)
	}
	if run, how := p.say(t, "and more"); run != first || how != "input" {
		t.Fatalf("the next one joins it: %s as %s", run, how)
	}
	p.finish(t, 204)
	if code, run := p.next(t); code != 200 || run["id"] != first || run["task"] != "after the close" {
		t.Fatalf("next: %d %v", code, run)
	}
	p.runID = first
	if evs, _, _ := p.input(t, "after=0&wait=1s"); len(evs) != 1 || evs[0].Data != "and more" {
		t.Fatalf("input of the next run: %+v", evs)
	}
}

func TestFinishWithoutLastInputAsOlderRunnersSendIt(t *testing.T) {
	p := talk(t)
	p.say(t, "perhaps taken")
	p.finish(t, 400, "X-Run-Last-Input", "x")
	p.finish(t, 204)
	if code, run := p.next(t); code != 204 {
		t.Fatalf("what an older runner took is not known: nothing may be repeated: %v", run)
	}
}

// A runner that asks is told at once that a run waits, with the messages sent before; one that
// does not ask (an older release) sees no difference.
func TestInputPollTellsOfAQueuedRun(t *testing.T) {
	p := talk(t)
	go func() {
		time.Sleep(300 * time.Millisecond)
		_, _ = p.s.orch.CreateRun(t.Context(), p.sb.ID, "another task")
	}()
	evs, h, took := p.input(t, "after=0&wait=20s&queued=0")
	if len(evs) != 0 || h.Get("X-Run-Queued") != "1" || took > 5*time.Second {
		t.Fatalf("poll: %v, X-Run-Queued %q after %v", evs, h.Get("X-Run-Queued"), took)
	}
	if _, _, took := p.input(t, "after=0&wait=1s&queued=1"); took < time.Second {
		t.Fatalf("known already: the poll must wait, not spin (%v)", took)
	}
	if _, h, took := p.input(t, "after=0&wait=1s"); took < time.Second || h.Get("X-Run-Queued") != "" {
		t.Fatalf("an older runner's poll changed: %v %v", took, h)
	}
}
