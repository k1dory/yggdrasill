package httpapi

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

type partialFrame struct{ id, event, data string }

// partialStream reads a conversation's stream frame by frame.
func partialStream(t *testing.T, p *round2Pod, query string) func() partialFrame {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages/stream"+query, nil)
	req.Header.Set("Authorization", "Bearer t0k")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	lines := bufio.NewScanner(resp.Body)
	return func() (f partialFrame) {
		t.Helper()
		defer time.AfterFunc(5*time.Second, func() { resp.Body.Close() }).Stop()
		for lines.Scan() {
			k, v, _ := strings.Cut(lines.Text(), ": ")
			switch k {
			case "id":
				f.id = v
			case "event":
				f.event = v
			case "data":
				f.data = v
			case "":
				if f.event != "" {
					return f
				}
			}
		}
		t.Fatalf("the stream ended: %v", lines.Err())
		return f
	}
}

func (p *round2Pod) partial(t *testing.T, key, kind string, offset int, text string) int {
	t.Helper()
	resp, _ := call(t, "POST", p.s.gateway.URL+"/agent/runs/"+p.runID+"/partial", "",
		map[string]any{"message_key": key, "kind": kind, "offset": offset, "text": text}, p.headers())
	return resp.StatusCode
}

func TestPartialTextIsStreamed(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	next := partialStream(t, p, "?partial=true")
	if f := next(); f.event != "user" {
		t.Fatalf("first %+v", f)
	}
	want := func(next func() partialFrame, w model.MessagePartial) {
		t.Helper()
		f := next()
		var got model.MessagePartial
		if err := json.Unmarshal([]byte(f.data), &got); err != nil || f.event != "partial" || f.id != "" {
			t.Fatalf("%+v: %v", f, err)
		}
		if w.RunID = p.runID; got != w {
			t.Fatalf("got %+v, want %+v", got, w)
		}
	}
	put := func(key, kind string, offset int, text string) {
		t.Helper()
		if code := p.partial(t, key, kind, offset, text); code != 204 {
			t.Fatalf("partial: %d", code)
		}
	}
	put("a-1", "thought", 0, "hm")
	want(next, model.MessagePartial{MessageKey: "a-1", Kind: "thought", Text: "hm"})
	put("a-2", "message", 0, "При")
	want(next, model.MessagePartial{MessageKey: "a-2", Kind: "message", Text: "При"})
	put("a-2", "message", 3, "вет\x00")
	want(next, model.MessagePartial{MessageKey: "a-2", Kind: "message", Offset: 3, Text: "вет\uFFFD"})
	// A client that connects now gets it from the beginning.
	other := partialStream(t, p, "?partial=true")
	if f := other(); f.event != "user" {
		t.Fatalf("first %+v", f)
	}
	want(other, model.MessagePartial{MessageKey: "a-2", Kind: "message", Text: "Привет\uFFFD"})

	if code, body := p.post(t, "b1", `{"type":"acp.message","message_key":"a-2","text":"Привет!"}`); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	f := next()
	var m model.Message
	if err := json.Unmarshal([]byte(f.data), &m); err != nil || f.event != "assistant" || f.id != fmt.Sprint(m.ID) || m.MessageKey != "a-2" || m.Text != "Привет!" {
		t.Fatalf("the finished turn: %+v %v", f, err)
	}
	want(next, model.MessagePartial{MessageKey: "a-2", Kind: "message", Offset: 7, Done: true})
	if code := p.partial(t, "a-2", "message", 0, "late"); code != 409 {
		t.Fatalf("a draft of a finished message: %d", code)
	}

	// The run ends under a draft.
	put("a-3", "message", 0, "and")
	want(next, model.MessagePartial{MessageKey: "a-3", Kind: "message", Text: "and"})
	if resp, body := call(t, "POST", p.s.gateway.URL+"/agent/runs/"+p.runID+"/finish", "", `{"exit_code":0}`, p.headers()); resp.StatusCode != 204 {
		t.Fatalf("finish: %d %s", resp.StatusCode, body)
	}
	if f := next(); f.event != "system" {
		t.Fatalf("%+v", f)
	}
	want(next, model.MessagePartial{MessageKey: "a-3", Kind: "message", Offset: 3, Done: true})
	if code := p.partial(t, "a-4", "message", 0, "x"); code != 409 {
		t.Fatalf("a draft of a run that is over: %d", code)
	}
}

// A client that did not ask sees the stream it always saw.
func TestPartialTextOnlyForThoseWhoAsk(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	next := partialStream(t, p, "")
	next()
	if code := p.partial(t, "a-1", "message", 0, "Hel"); code != 204 {
		t.Fatalf("partial: %d", code)
	}
	if code, body := p.post(t, "b1", `{"type":"acp.message","message_key":"a-1","text":"Hello"}`); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if f := next(); f.event != "assistant" {
		t.Fatalf("%+v", f)
	}
	p.api(t, "GET", "/messages/stream?partial=maybe", nil, 400)
	for _, bad := range []struct {
		key, kind string
		offset    int
		text      string
	}{{"", "message", 0, "x"}, {strings.Repeat("k", 65), "message", 0, "x"}, {"k", "tool", 0, "x"}, {"k", "message", -1, "x"}, {"k", "message", 65536, "x"}} {
		if code := p.partial(t, bad.key, bad.kind, bad.offset, bad.text); code != 400 {
			t.Errorf("%.10s %s %d: %d", bad.key, bad.kind, bad.offset, code)
		}
	}
}

// Turned off by the administrator: the runner is told to stop, the reader sees finished turns only.
func TestPartialTextTurnedOff(t *testing.T) {
	p := newRound2Pod(t)
	p.s.orch.Cfg.NoPartialText = true
	p.claim(t)
	next := partialStream(t, p, "?partial=true")
	next()
	if code := p.partial(t, "a-1", "message", 0, "Hel"); code != 404 {
		t.Fatalf("partial: %d", code)
	}
	if code, body := p.post(t, "b1", `{"type":"acp.message","message_key":"a-1","text":"Hello"}`); code != 200 {
		t.Fatalf("%d %s", code, body)
	}
	if f := next(); f.event != "assistant" {
		t.Fatalf("%+v", f)
	}
}
