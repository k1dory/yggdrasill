package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

type sinkFunc func(string) error

func (f sinkFunc) Send(s string) error { return f(s) }
func (sinkFunc) Close() error          { return nil }

// A message written to a harness's stdin counts as taken once the harness starts a turn after it.
func TestWrittenIsNotTaken(t *testing.T) {
	const answer = `{"type":"assistant","message":{"content":[{"type":"text","text":"hm"}]}}`
	l := &inputLog{}
	stdin := sinkFunc(func(string) error { return nil })
	expect := func(when string, taken, last int64) {
		t.Helper()
		if l.taken() != taken || l.last() != last {
			t.Fatalf("%s: taken %d, last %d; want %d, %d", when, l.taken(), l.last(), taken, last)
		}
	}
	_ = l.send(stdin, 11, "during the task's turn")
	l.sawLine(answer)
	expect("still the task's turn", 0, 11)
	l.sawLine(turnEnd)
	expect("the turn is over", 0, 11)
	l.sawLine(answer)
	expect("the next turn began", 11, 11)
	l.sawLine(turnEnd)
	_ = l.send(stdin, 12, "written")
	expect("written", 11, 12)
	_ = l.send(sinkFunc(func(string) error { return errors.New("closed") }), 13, "refused")
	expect("refused", 11, 12)
}

// A harness that does not read its stdin holds the write, never the calls that report the run.
func TestBlockedWriteDoesNotHoldTheReport(t *testing.T) {
	l, writing, release := &inputLog{}, make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- l.send(sinkFunc(func(string) error { close(writing); <-release; return nil }), 11, "x")
	}()
	<-writing
	got := make(chan int64, 1)
	go func() { got <- l.taken() }()
	select {
	case n := <-got:
		if n != 0 {
			t.Errorf("taken %d", n)
		}
	case <-time.After(5 * time.Second):
		t.Error("taken waits for the write")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// The runner says what was taken while it works, not only at the end; once its input is closed it
// asks for a cancel only, so messages are not handed out to be dropped.
func TestRunnerReportsInputWhileItWorks(t *testing.T) {
	log := []model.Event{{ID: 11, Type: model.EventInput, Data: "second"}, {ID: 12, Type: model.EventRunClose}}
	s := &conversationServer{input: func(id int64, _ []string) []model.Event { return after(log, id) }}
	taken, watched := map[int64]bool{}, false
	inner := s
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/agent/runs/run_talk/") && !strings.HasSuffix(r.URL.Path, "/finish") {
			n, err := strconv.ParseInt(r.Header.Get("X-Run-Input-Taken"), 10, 64)
			inner.mu.Lock()
			if err == nil {
				taken[n] = true
			}
			if strings.HasSuffix(r.URL.Path, "/input") && r.URL.Query().Get("after") == "12" && r.URL.Query().Get("watch") == "1" {
				watched = true
			}
			inner.mu.Unlock()
		}
		inner.ServeHTTP(w, r)
	}))
	defer srv.Close()
	script := `while read -r line; do echo '{"type":"assistant","message":{"content":[{"type":"text","text":"hm"}]}}'; echo '` + turnEnd + `'; done; sleep 1`
	h := serveConversationAt(t, s, srv, script, "600")
	s.mu.Lock()
	defer s.mu.Unlock()
	if !taken[0] || !taken[11] || !watched {
		t.Fatalf("reported %v, watched for a cancel after the close: %v", taken, watched)
	}
	if h.Get("X-Run-Last-Input") != "11" || h.Get("X-Run-Input-Taken") != "11" {
		t.Fatalf("finish: %v", h)
	}
}
