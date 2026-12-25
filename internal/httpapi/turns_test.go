package httpapi

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"agent-sandbox/internal/model"
)

// turnLine is one turn of the conversation as a client reads it.
type turnLine struct {
	ID        int64  `json:"id"`
	RunID     string `json:"run_id"`
	Role      string `json:"role"`
	Text      string `json:"text"`
	MessageID string `json:"message_id"`
	Turn      *struct {
		N          int      `json:"n"`
		MessageIDs []string `json:"message_ids"`
		Resumes    string   `json:"resumes"`
	} `json:"turn"`
}

func (p *round2Pod) turnLines(t *testing.T, query string) (out []turnLine) {
	t.Helper()
	if err := json.Unmarshal(p.api(t, "GET", "/messages?raw=true"+query, nil, 200), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func (p *round2Pod) line(t *testing.T, body, turn string) {
	t.Helper()
	if turn != "" {
		body = body[:len(body)-1] + `,"turn":` + turn + "}"
	}
	if code, out := p.post(t, "b-"+body, body); code != 200 {
		t.Fatalf("output: %d %s", code, out)
	}
}

const (
	saidPart = `{"type":"acp.message","text":%q}`
	askedFor = `{"type":"acp.request","request":{"request_id":"q1","kind":"permission","title":"Edit?","options":[{"id":"yes","name":"Allow"}]}}`
	turnOver = `{"type":"acp.turn_end","stop_reason":"end_turn"}`
)

// A forced rollout interrupts the turn of one message, the sandbox goes on with it in a new run, and
// the next message joins that run: everything the agent writes names the message it is about.
func TestWhatTheAgentWritesNamesItsMessage(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		p.s.orch.Cfg.Versions = map[string]string{"next": "registry/agent:2"}
		p.line(t, fmt.Sprintf(saidPart, "of the task"), `{"n":1,"task":true}`)
		p.line(t, turnOver, `{"n":1,"task":true}`)
		first := p.post1(t, fields{"text": "first"})
		evs, _, _ := p.input(t, "after=0&wait=1s")
		if len(evs) != 1 {
			t.Fatalf("input %+v", evs)
		}
		p.line(t, fmt.Sprintf(saidPart, "half of"), fmt.Sprintf(`{"n":2,"inputs":[%d]}`, evs[0].ID))
		cut := p.runID
		resp, body := call(t, "POST", p.s.platform.URL+"/v1/rollouts", "t0k", map[string]any{"version": "next", "sandbox": p.sb.ID, "force": true}, nil)
		if resp.StatusCode != 200 {
			t.Fatalf("rollout: %d %s", resp.StatusCode, body)
		}
		next := p.queued(t)
		if next == nil || next.Mode != model.RunResume || next.ResumeOf != cut {
			t.Fatalf("next run %+v", next)
		}
		p.bootstrap(t)
		if r := p.takeRun(t); r.ID != next.ID {
			t.Fatalf("claimed %+v", r)
		}
		p.runID = next.ID
		second := p.post1(t, fields{"text": "second"})
		if evs, _, _ = p.input(t, "after=0&wait=1s"); second.Run.ID != next.ID || len(evs) != 1 {
			t.Fatalf("said to %s, input %+v", second.Run.ID, evs)
		}

		goesOn, answers := fmt.Sprintf(`{"n":1,"resumes":%q}`, cut), fmt.Sprintf(`{"n":2,"inputs":[%d]}`, evs[0].ID)
		p.line(t, fmt.Sprintf(saidPart, "the other half"), goesOn)
		p.line(t, turnOver, goesOn)
		p.line(t, fmt.Sprintf(saidPart, "looking"), answers)
		p.line(t, askedFor, answers)
		p.line(t, turnOver, answers)
		p.line(t, fmt.Sprintf(saidPart, "of an older runner"), "")

		all := p.turnLines(t, "")
		var got []string
		for _, m := range all {
			if m.RunID != next.ID || m.Role == model.RoleUser || m.Role == model.RoleSystem {
				continue
			}
			if m.Turn == nil {
				got = append(got, m.Role+" -")
				continue
			}
			got = append(got, fmt.Sprintf("%s %d %v %s", m.Role, m.Turn.N, m.Turn.MessageIDs, m.Turn.Resumes))
		}
		one, two := fmt.Sprintf(" 1 [%s] %s", first.MessageID, cut), fmt.Sprintf(" 2 [%s] ", second.MessageID)
		want := []string{"assistant" + one, "log" + one, "assistant" + two, "request" + two, "log" + two, "assistant -"}
		if !slices.Equal(got, want) {
			t.Fatalf("got\n%q\nwant\n%q", got, want)
		}

		// A client that starts in the middle, from the history or the stream, on any replica, reads the
		// same: nothing before the cursor is needed.
		other := *p
		other.s = newStack(t)
		other.s.orch.Store, other.s.reg.Store = p.s.orch.Store, p.s.orch.Store
		for i, m := range all {
			page := other.turnLines(t, fmt.Sprintf("&after=%d", m.ID))
			if a, b := asJSON(t, page), asJSON(t, all[i+1:]); a != b {
				t.Fatalf("after %d:\n%s\nwant\n%s", m.ID, a, b)
			}
		}
		stream := partialStream(t, p, fmt.Sprintf("?raw=true&after=%d", all[len(all)-7].ID))
		for _, m := range all[len(all)-6:] {
			var f turnLine
			if err := json.Unmarshal([]byte(stream().data), &f); err != nil || asJSON(t, f) != asJSON(t, m) {
				t.Fatalf("streamed %s, want %s (%v)", asJSON(t, f), asJSON(t, m), err)
			}
		}
	})
}

// The text being written names its turn by its number: the messages come with the finished turn.
func TestADraftNamesItsTurn(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	stream := partialStream(t, p, "?partial=true")
	stream() // the task
	for key, want := range map[string]int{"0a1b2c3d-t2-5": 2, "0a1b2c3d-5": 0} {
		if code := p.partial(t, key, "message", 0, "Hel"); code != 204 {
			t.Fatalf("partial: %d", code)
		}
		var f struct {
			Key  string `json:"message_key"`
			Turn int    `json:"turn_n"`
			Done bool
		}
		for f.Key != key || f.Done {
			f.Turn = 0
			if err := json.Unmarshal([]byte(stream().data), &f); err != nil {
				t.Fatal(err)
			}
		}
		if f.Turn != want {
			t.Fatalf("%s is of turn %d, want %d", key, f.Turn, want)
		}
	}
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
