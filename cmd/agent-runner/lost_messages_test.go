package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// conversationServer hands one run to the runner under test and answers its input polls.
type conversationServer struct {
	mu     sync.Mutex
	run    model.Run
	input  func(after int64, output []string) []model.Event
	queued func(output []string) bool // another run waits (nil: a control plane that never says)
	handed bool
	output []string
	result chan http.Header // of the /finish call
}

func (s *conversationServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	switch {
	case strings.HasSuffix(path, "/runs/next"):
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.handed {
			s.handed = true
			_ = json.NewEncoder(w).Encode(s.run)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case strings.HasSuffix(path, "/events"):
		var b strings.Builder
		buf := make([]byte, 4096)
		for {
			n, err := r.Body.Read(buf)
			b.Write(buf[:n])
			if err != nil {
				break
			}
		}
		s.mu.Lock()
		s.output = append(s.output, strings.Split(strings.TrimSpace(b.String()), "\n")...)
		s.mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	case strings.HasSuffix(path, "/input"):
		after, _ := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		s.mu.Lock()
		evs := s.input(after, s.output)
		queued := s.queued != nil && r.URL.Query().Get("queued") != "" && s.queued(s.output)
		s.mu.Unlock()
		if evs == nil {
			time.Sleep(20 * time.Millisecond)
			evs = []model.Event{}
		}
		if queued {
			w.Header().Set("X-Run-Queued", "1")
		}
		_ = json.NewEncoder(w).Encode(evs)
	case strings.HasSuffix(path, "/finish"):
		select {
		case s.result <- r.Header.Clone():
		default:
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		_, _ = w.Write([]byte("[]"))
	}
}

func (s *conversationServer) said(text string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Contains(strings.Join(s.output, "\n"), text)
}

// serveConversation runs a stream-json harness (a shell script) against s until its run is finished.
func serveConversation(t *testing.T, s *conversationServer, script, idle string) http.Header {
	t.Helper()
	srv := httptest.NewServer(s)
	defer srv.Close()
	return serveConversationAt(t, s, srv, script, idle)
}

// serveConversationAt is serveConversation with s behind srv.
func serveConversationAt(t *testing.T, s *conversationServer, srv *httptest.Server, script, idle string) http.Header {
	t.Helper()
	_, _, _ = setupACP(t, "")
	t.Setenv("ACP_FAKE_AGENT", "")
	t.Setenv("SANDBOX_MCP_SERVERS", "")
	t.Setenv("SANDBOX_INSTRUCTIONS", "")
	t.Setenv("HARNESS_INPUT", harness.InputStreamJSON)
	t.Setenv("HARNESS_CHAT_IDLE", idle)
	t.Setenv("HARNESS_CMD", script)
	s.result = make(chan http.Header, 1)
	if s.run.ID == "" {
		s.run = model.Run{ID: "run_talk", Task: "first", Attempt: 1}
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { serveRuns(ctx, &client{base: srv.URL, http: srv.Client()}); close(done) }()
	defer func() { cancel(); <-done }()
	select {
	case h := <-s.result:
		return h
	case <-time.After(15 * time.Second):
		t.Fatal("the run was not finished")
		return nil
	}
}

const turnEnd = `{"type":"result","subtype":"success"}`

// echoHarness answers every message with a turn, and lingers after its input ends, as an agent
// that writes its state does: messages sent meanwhile find the conversation closed.
const echoHarness = `while read -r line; do echo "got: $line"; echo '` + turnEnd + `'; done; sleep 1.5`

func after(evs []model.Event, id int64) []model.Event {
	for i, e := range evs {
		if e.ID > id {
			return evs[i:]
		}
	}
	return nil
}

func TestMessageAfterCloseIsReportedAsNotTaken(t *testing.T) {
	log := []model.Event{{ID: 11, Type: model.EventInput, Data: "second"}, {ID: 12, Type: model.EventRunClose}, {ID: 13, Type: model.EventInput, Data: "too late"}}
	s := &conversationServer{input: func(id int64, _ []string) []model.Event { return after(log, id) }}
	h := serveConversation(t, s, echoHarness, "600")
	if got := h.Get("X-Run-Last-Input"); got != "11" {
		t.Fatalf("X-Run-Last-Input = %q, want 11: the message after the close was not taken", got)
	}
	if !s.said("second") || s.said("too late") {
		t.Fatalf("output %q", s.output)
	}
}

func TestMessageAfterIdleCloseIsReportedAsNotTaken(t *testing.T) {
	var turn time.Time
	s := &conversationServer{input: func(id int64, out []string) []model.Event {
		if turn.IsZero() && strings.Contains(strings.Join(out, "\n"), turnEnd) {
			turn = time.Now()
		}
		// 1 s of silence closes the conversation, the harness lingers 1.5 s more.
		if turn.IsZero() || time.Since(turn) < 1600*time.Millisecond {
			return nil
		}
		return after([]model.Event{{ID: 21, Type: model.EventInput, Data: "too late"}}, id)
	}}
	h := serveConversation(t, s, echoHarness, "1")
	if got := h.Get("X-Run-Last-Input"); got != "0" {
		t.Fatalf("X-Run-Last-Input = %q, want 0: the harness took no input", got)
	}
}

// A queued run ends the open conversation right after its turn, and never cuts the turn.
func TestQueuedRunDoesNotWaitForTheIdlePeriod(t *testing.T) {
	s := &conversationServer{input: func(int64, []string) []model.Event { return nil }, queued: func([]string) bool { return true }}
	// The turn takes 1.5 s; an input that ended before it did is a turn cut short.
	script := `read -r line; exec 3<&0; (cat <&3 >/dev/null; : > "$HOME/eof") & sleep 1.5; [ -e "$HOME/eof" ] && echo "cut short"; echo "answer"; echo '` + turnEnd + `'; wait`
	start := time.Now()
	serveConversation(t, s, script, "600")
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("the queued run waited %v", d)
	}
	if !s.said("answer") || s.said("cut short") {
		t.Fatalf("the turn in progress must run to its end: %q", s.output)
	}
}

// With no run queued the conversation stays open for the whole idle period, as before.
func TestConversationStaysOpenWithoutAQueuedRun(t *testing.T) {
	var turn time.Time
	s := &conversationServer{queued: func([]string) bool { return false }}
	s.input = func(id int64, out []string) []model.Event {
		if turn.IsZero() && strings.Contains(strings.Join(out, "\n"), turnEnd) {
			turn = time.Now()
		}
		if turn.IsZero() || time.Since(turn) < 2*time.Second {
			return nil
		}
		return after([]model.Event{{ID: 31, Type: model.EventInput, Data: "still here?"}, {ID: 32, Type: model.EventRunClose}}, id)
	}
	h := serveConversation(t, s, echoHarness, "600")
	if !s.said("still here?") || h.Get("X-Run-Last-Input") != "31" {
		t.Fatalf("output %q, last input %q", s.output, h.Get("X-Run-Last-Input"))
	}
}

// A session that cannot be continued is told in the run's output, in a line of its own.
func TestLostSessionIsAnEvent(t *testing.T) {
	clearACPEnv(t)
	run := &model.Run{ID: "run_2", Task: "go on", ResumeOf: "run_1", Session: "old", Mode: model.RunMessage}
	reset := func(lines []string) string {
		for _, l := range lines {
			if strings.Contains(l, `"acp.session_reset"`) {
				return l
			}
		}
		return ""
	}
	broken := &coreConn{newRes: acp.NewSessionResponse{SessionId: "new"}, loadErr: errors.New("no such session")}
	broken.init.AgentCapabilities.LoadSession = true
	_, lines := runCore(t, broken, nil, run)
	l := reset(lines)
	if !strings.Contains(l, `"previous_session_id":"old"`) || !strings.Contains(l, `"session_id":"new"`) {
		t.Fatalf("no acp.session_reset for a session that could not be loaded: %q", lines)
	}
	if role, text := harness.ParseMessage(l); role != model.RoleSystem || text == "" {
		t.Fatalf("the conversation must show it: role %q text %q", role, text)
	}
	loaded := &coreConn{}
	loaded.init.AgentCapabilities.LoadSession = true
	if _, lines := runCore(t, loaded, nil, run); reset(lines) != "" {
		t.Fatalf("a continued session is no reset: %q", lines)
	}
	if _, lines := runCore(t, &coreConn{newRes: acp.NewSessionResponse{SessionId: "s"}}, nil, &model.Run{ID: "r", Task: "x"}); reset(lines) != "" {
		t.Fatalf("a first session is no reset: %q", lines)
	}
}

func TestLostSessionWithoutResumeCommandIsAnEvent(t *testing.T) {
	t.Setenv("HARNESS_RESUME_CMD", "")
	s := &conversationServer{input: func(id int64, _ []string) []model.Event {
		return after([]model.Event{{ID: 41, Type: model.EventRunClose}}, id)
	}, run: model.Run{ID: "run_talk", Task: "go on", ResumeOf: "run_1", Session: "old", Mode: model.RunMessage}}
	serveConversation(t, s, echoHarness, "600")
	if !s.said(`"acp.session_reset"`) {
		t.Fatalf("output %q", s.output)
	}
}
