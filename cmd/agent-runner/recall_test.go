package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// A message is given back while it waits, and stays the agent's once it was offered to the turn and
// taken. What was given back does not count as taken by what came after it.
func TestAWaitingMessageIsGivenBack(t *testing.T) {
	q, log := newPromptQueue(), &inputLog{}
	q.setTurn(true)
	for id := int64(1); id <= 3; id++ {
		if err := log.send(q, id, "m"); err != nil {
			t.Fatal(err)
		}
	}
	if !log.recall(t.Context(), 2) || log.recall(t.Context(), 2) || log.recall(t.Context(), 9) {
		t.Fatal("2 is given back once, 9 was never here")
	}
	for _, want := range []int64{1, 3} {
		if m, ok := q.nextMessage(t.Context()); !ok || m.id != want || log.last() != want {
			t.Fatalf("next %+v, last %d; want %d", m, log.last(), want)
		}
	}
	if log.recall(t.Context(), 3) {
		t.Fatal("the agent has 3")
	}
}

// The turn is being offered the message: the answer waits for its decision.
func TestAMessageOfferedToATurnIsNotGivenBackTwice(t *testing.T) {
	for _, takes := range []bool{true, false} {
		q, log := newPromptQueue(), &inputLog{}
		held, release := make(chan struct{}), make(chan struct{})
		q.setSteer(func(string) bool { close(held); <-release; return takes })
		q.setTurn(true)
		if err := log.send(q, 5, "join"); err != nil {
			t.Fatal(err)
		}
		<-held
		got := make(chan bool)
		go func() { got <- log.recall(t.Context(), 5) }()
		select {
		case <-got:
			t.Fatal("answered before the turn did")
		case <-time.After(150 * time.Millisecond):
		}
		close(release)
		if done := <-got; done == takes || log.last() != map[bool]int64{true: 5, false: 0}[takes] {
			t.Fatalf("turn takes it: %v; given back: %v, last %d", takes, done, log.last())
		}
	}
}

// forwardInput answers the control plane before it returns, also when the run ends meanwhile, and says
// it again when it was not heard.
func TestTheRunnerAnswersARecall(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	polls, answers := 0, []string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			var b struct{ Recalled bool }
			_ = json.NewDecoder(r.Body).Decode(&b)
			answers = append(answers, strings.TrimPrefix(r.URL.Path, "/agent/runs/r/input/")+map[bool]string{true: " back", false: " kept"}[b.Recalled])
			cancel() // the run ends with the first answer lost
			w.WriteHeader(map[bool]int{true: 503, false: 204}[len(answers) == 1])
			return
		}
		if polls++; polls > 1 {
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode([]model.Event{{ID: 7, Type: model.EventInput, Data: "x"}, {ID: 8, Type: model.EventRecall, Data: "7"}})
	}))
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	q := newPromptQueue()
	q.setTurn(true)
	forwardInput(ctx, c, "r", q, cancel, newChat(harness.InputACP, time.Minute))
	if strings.Join(answers, ",") != "7 back,7 back" || c.inputLog("r").last() != 0 {
		t.Fatalf("answers %q, last %d", answers, c.inputLog("r").last())
	}
}
