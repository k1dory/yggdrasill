package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// draftServer is a control plane that keeps drafts; answer, when set, decides the n-th call.
type draftServer struct {
	mu     sync.Mutex
	text   map[string]string
	kinds  map[string]string
	calls  int
	answer func(n int) int
}

func (s *draftServer) client(t *testing.T) *client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.calls++
		if s.answer != nil {
			if code := s.answer(s.calls); code != 0 {
				w.WriteHeader(code)
				return
			}
		}
		var d harness.Draft
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil || r.URL.Path != "/agent/runs/r1/partial" {
			t.Errorf("%s: %v", r.URL.Path, err)
		}
		kept := []rune(s.text[d.MessageKey])
		if d.Offset > len(kept) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if s.text == nil {
			s.text, s.kinds = map[string]string{}, map[string]string{}
		}
		s.text[d.MessageKey], s.kinds[d.MessageKey] = string(kept[:d.Offset])+d.Text, d.Kind
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	return &client{base: srv.URL, http: srv.Client()}
}

func (s *draftServer) wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		s.mu.Lock()
		done := ok()
		s.mu.Unlock()
		if done {
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t.Fatalf("%s: %d calls, %v", what, s.calls, s.text)
}

func (s *draftServer) has(text, kind string) func() bool {
	return func() bool {
		for k, v := range s.text {
			if v == text && s.kinds[k] == kind {
				return true
			}
		}
		return false
	}
}

func TestACPTextIsSentWhileItIsWritten(t *testing.T) {
	clearACPEnv(t)
	s := &draftServer{}
	cl := &acpClient{drafts: newDrafts()}
	go cl.drafts.send(t.Context(), s.client(t), "r1")
	say := func(u acp.SessionUpdate) { _ = cl.SessionUpdate(t.Context(), acp.SessionNotification{Update: u}) }
	conn := &coreConn{prompt: func(int, string) (acp.PromptResponse, error) {
		say(acp.UpdateAgentThoughtText("hm"))
		s.wait(t, "the thought", s.has("hm", harness.DraftThought))
		say(acp.UpdateAgentMessageText("При"))
		s.wait(t, "the beginning", s.has("При", harness.DraftMessage))
		say(acp.UpdateAgentMessageText("вет"))
		s.wait(t, "the rest", s.has("Привет", harness.DraftMessage))
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}}
	_, lines := runCore(t, conn, cl, &model.Run{ID: "r1", Task: "go"})
	finished := map[string]string{}
	for _, l := range lines {
		if k := harness.MessageKey(l); k != "" {
			var v harness.ACPLine
			_ = json.Unmarshal([]byte(l), &v)
			finished[k] = v.Text
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(finished) != 2 || len(s.text) != 2 {
		t.Fatalf("finished %v, drafts %v", finished, s.text)
	}
	for k, v := range s.text {
		if finished[k] != v {
			t.Errorf("draft %s %q, finished %q", k, v, finished[k])
		}
	}
}

// A control plane that lost the draft gets it from the beginning; one that does not know the call
// is not asked again.
func TestDraftsAndTheControlPlane(t *testing.T) {
	s := &draftServer{answer: func(n int) int {
		if n == 2 {
			return http.StatusConflict
		}
		return 0
	}}
	d := newDrafts()
	go d.send(t.Context(), s.client(t), "r1")
	d.add(harness.DraftMessage, " ")
	d.add(harness.DraftMessage, "one")
	s.wait(t, "the first", s.has(" one", harness.DraftMessage))
	d.add(harness.DraftMessage, " two")
	s.wait(t, "from the beginning", s.has(" one two", harness.DraftMessage))
	d.add(harness.DraftMessage, strings.Repeat("я", harness.MaxDraft))
	s.wait(t, "no more than is shown", func() bool {
		for _, v := range s.text {
			return len([]rune(v)) == harness.MaxDraft
		}
		return false
	})

	old := &draftServer{answer: func(int) int { return http.StatusNotFound }}
	d, gone := newDrafts(), make(chan struct{})
	c := old.client(t)
	go func() { d.send(t.Context(), c, "r1"); close(gone) }()
	d.add(harness.DraftMessage, "one")
	select {
	case <-gone:
	case <-time.After(5 * time.Second):
		t.Fatal("still sending to a control plane that does not know the call")
	}
	d.add(harness.DraftMessage, "two") // nobody reads: must not block
	d.add(harness.DraftMessage, "three")
	if key := d.end(); key == "" || old.calls != 1 {
		t.Fatalf("key %q, %d calls", key, old.calls)
	}
}

func TestALongDraftGoesLessOften(t *testing.T) {
	for length, want := range map[int]time.Duration{10: draftInterval, 4000: draftInterval, 16000: time.Second, harness.MaxDraft: 4096 * time.Millisecond} {
		if got := draftPause(length); got != want {
			t.Errorf("%d characters: %v, want %v", length, got, want)
		}
	}
}
