package httpapi

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

func (p *round2Pod) chat(t *testing.T, title string) string {
	t.Helper()
	var c model.Chat
	_ = json.Unmarshal(p.api(t, "POST", "/chats", map[string]string{"title": title}, 201), &c)
	return c.ID
}

func (p *round2Pod) sayIn(t *testing.T, chat, text string) (r model.Run, delivery string) {
	t.Helper()
	var m struct {
		Run      model.Run `json:"run"`
		Delivery string    `json:"delivery"`
	}
	_ = json.Unmarshal(p.api(t, "POST", "/messages", map[string]string{"text": text, "chat": chat}, 202), &m)
	return m.Run, m.Delivery
}

// end reports the harness's session and finishes the run in progress.
func (p *round2Pod) end(t *testing.T, r model.Run, session string) {
	t.Helper()
	p.runID = r.ID
	if code, body := p.post(t, "s-"+r.ID, fmt.Sprintf(`{"type":"system","subtype":"init","session_id":%q}`, session)); code != 200 {
		t.Fatalf("output: %d %s", code, body)
	}
	p.finish(t, 204)
}

// said is what people said in the chat ("": in all of them).
func (p *round2Pod) said(t *testing.T, chat string) (out []string) {
	t.Helper()
	path := "/messages"
	if chat != "" {
		path += "?chat=" + chat
	}
	var msgs []model.Message
	_ = json.Unmarshal(p.api(t, "GET", path, nil, 200), &msgs)
	for _, m := range msgs {
		if m.Role == model.RoleUser {
			out = append(out, m.Text)
		}
	}
	return out
}

func TestChatsAreOpenedListedAndRenamed(t *testing.T) {
	p := newRound2Pod(t)
	key := map[string]string{"Idempotency-Key": "k1"}
	var ids []string
	for range 2 {
		resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/chats", "t0k", map[string]string{"title": "first"}, key)
		var c model.Chat
		if err := json.Unmarshal(body, &c); err != nil || resp.StatusCode != 201 {
			t.Fatalf("open: %d %s", resp.StatusCode, body)
		}
		ids = append(ids, c.ID)
	}
	if ids[0] != ids[1] {
		t.Fatalf("one key opened %v", ids)
	}
	p.api(t, "PATCH", "/chats/"+ids[0], map[string]string{"title": "renamed"}, 200)
	p.api(t, "PATCH", "/chats/"+ids[0], map[string]string{}, 400)
	p.api(t, "PATCH", "/chats/main", map[string]string{"title": "x"}, 400)
	p.api(t, "PATCH", "/chats/chat_none", map[string]string{"title": "x"}, 404)
	var chats []model.Chat
	_ = json.Unmarshal(p.api(t, "GET", "/chats", nil, 200), &chats)
	if len(chats) != 2 || chats[0].ID != "main" || chats[1].ID != ids[0] || chats[1].Title != "renamed" {
		t.Fatalf("chats %+v", chats)
	}
	p.api(t, "POST", "/messages", map[string]string{"text": "x", "chat": "chat_none"}, 404)
	p.api(t, "POST", "/runs", map[string]string{"task": "x", "chat": "chat_none"}, 404)
	p.api(t, "GET", "/messages?chat=chat_none", nil, 404)
	p.api(t, "GET", "/runs?chat=chat_none", nil, 404)
}

// Two chats, both talked to all the time: each keeps its own session and messages, and neither
// holds the other for longer than its run in progress.
func TestChatsTakeTurnsAndShareNoContext(t *testing.T) {
	for _, input := range []string{"acp", "stream-json", "text"} {
		t.Run(input, func(t *testing.T) {
			p := newRound2Pod(t)
			p.s.orch.Cfg.DefaultHarnessInput = input
			main1 := p.take(t, true)
			side := p.chat(t, "side")

			side1, how := p.sayIn(t, side, "side one")
			if how != "new" || side1.ChatID != side || side1.ResumeOf != "" || side1.Session != "" {
				t.Fatalf("the first message of a chat is %s %+v", how, side1)
			}
			// The main chat goes on talking: its run in progress takes no more, another chat waits.
			main2, how := p.sayIn(t, "main", "main two")
			if main2.ID == main1.ID || how != "resumed" || main2.ResumeOf != main1.ID || main2.ChatID != "" {
				t.Fatalf("main two: %s %+v", how, main2)
			}
			if r, _ := p.sayIn(t, "", "main three"); r.ID != main2.ID {
				t.Fatalf("main three went to %s, want %s", r.ID, main2.ID)
			}
			p.api(t, "POST", "/runs/"+main1.ID+"/input", map[string]string{"text": "x"}, 409)

			p.end(t, main1, "session-main")
			if r := p.take(t, true); r.ID != side1.ID || r.Session != "" {
				t.Fatalf("after the main chat's run: %+v", r)
			}
			side2, how := p.sayIn(t, side, "side two")
			if how != "resumed" || side2.ResumeOf != side1.ID {
				t.Fatalf("side two: %s %+v", how, side2)
			}
			p.end(t, side1, "session-side")
			if r := p.take(t, true); r.ID != main2.ID || r.Session != "session-main" {
				t.Fatalf("the main chat's turn: %+v", r)
			}
			p.end(t, main2, "session-main")
			if r := p.take(t, true); r.ID != side2.ID || r.Session != "session-side" {
				t.Fatalf("the side chat's turn: %+v", r)
			}

			sides := []string{"side one", "side two"}
			if got := p.said(t, side); !slices.Equal(got, sides) {
				t.Fatalf("the side chat says %q", got)
			}
			for _, s := range p.said(t, "main") {
				if slices.Contains(sides, s) {
					t.Fatalf("the main chat says %q", s)
				}
			}
			if all, mainSaid := p.said(t, ""), p.said(t, "main"); len(all) != len(mainSaid)+2 {
				t.Fatalf("without chat: %q, main: %q", all, mainSaid)
			}
			var runs []model.Run
			_ = json.Unmarshal(p.api(t, "GET", "/runs?chat="+side, nil, 200), &runs)
			if len(runs) != 2 || runs[0].ID != side1.ID || runs[1].ID != side2.ID {
				t.Fatalf("runs of the side chat %+v", runs)
			}
		})
	}
}

// Alone, a chat is one open conversation, as the main one always was.
func TestAChatAloneKeepsItsRunOpen(t *testing.T) {
	p := newRound2Pod(t)
	p.s.orch.Cfg.DefaultHarnessInput = "acp"
	p.end(t, p.take(t, true), "session-main")
	side := p.chat(t, "")
	r, _ := p.sayIn(t, side, "one")
	p.take(t, true)
	if again, how := p.sayIn(t, side, "two"); again.ID != r.ID || how != "input" {
		t.Fatalf("two went to %s as %s", again.ID, how)
	}
	// What its agent never took stays in the chat, and so does the draft of what is written.
	if err := p.base.PutRunPartial(t.Context(), &store.RunPartial{SandboxID: p.sb.ID, RunID: r.ID, MessageKey: "k", Kind: "message", Text: "dra"}, 0); err != nil {
		t.Fatal(err)
	}
	mainChat := ""
	if d, err := p.s.orch.Draft(t.Context(), p.sb.ID, &mainChat); d != nil || err != nil {
		t.Fatalf("the main chat's draft: %+v %v", d, err)
	}
	if d, err := p.s.orch.Draft(t.Context(), p.sb.ID, &side); d == nil || d.Text != "dra" || err != nil {
		t.Fatalf("the chat's draft: %+v %v", d, err)
	}
	p.api(t, "POST", "/messages/close?chat=main", nil, 409)
	p.runID = r.ID
	p.finish(t, 204, "X-Run-Last-Input", "0")
	if next := p.queued(t); next == nil || next.ChatID != side || next.Task != "two" {
		t.Fatalf("carried on in %+v", next)
	}
	if got := p.said(t, "main"); !slices.Equal(got, []string{"once"}) {
		t.Fatalf("the main chat says %q", got)
	}
}

// A reader of a quiet chat moves past what the others write instead of reading it again each time.
func TestAReaderOfOneChatMovesPastTheOthers(t *testing.T) {
	p := newRound2Pod(t)
	side := p.chat(t, "")
	p.sayIn(t, "main", "loud")
	head, err := p.base.LastSandboxEventID(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	resp, body := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages?chat="+side, "t0k", nil, nil)
	if string(body) != "[]\n" || resp.Header.Get("X-Next-Cursor") != fmt.Sprint(head) {
		t.Fatalf("%s, next %s, want %d", body, resp.Header.Get("X-Next-Cursor"), head)
	}
}
