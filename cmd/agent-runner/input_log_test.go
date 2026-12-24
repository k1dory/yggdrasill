package main

import (
	"errors"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// Messages waiting for an ACP turn that fails were never given to the agent: the last input the
// runner reports is the one before them, and a message being steered counts only once taken.
func TestInputLogStopsBeforeWhatStillWaits(t *testing.T) {
	clearACPEnv(t)
	log := &inputLog{}
	conn := &coreConn{newRes: acp.NewSessionResponse{SessionId: "s"}}
	conn.prompt = func(n int, _ string) (acp.PromptResponse, error) {
		if n == 1 {
			return acp.PromptResponse{}, errors.New("the model is gone")
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	cl := &acpClient{emit: func(string) {}}
	code := driveACP(t.Context(), conn, cl, &model.Run{ID: "r", Task: "zero"}, cl.emit, newChat(harness.InputACP, chatIdle()), func(sink inputSink) {
		for i, m := range []string{"one", "two", "three"} {
			if err := log.send(sink, int64(101+i), m); err != nil {
				t.Error(err)
			}
		}
	})
	if code != 1 || log.last() != 101 {
		t.Fatalf("exit %d, last input %d, want 101 (its prompt failed; 102 and 103 were never sent)", code, log.last())
	}

	q, held, release := newPromptQueue(), make(chan struct{}), make(chan struct{})
	q.setSteer(func(string) bool { close(held); <-release; return true })
	q.setTurn(true)
	log = &inputLog{}
	if err := log.send(q, 201, "join"); err != nil {
		t.Fatal(err)
	}
	<-held
	if got := log.last(); got != 0 {
		t.Fatalf("a message the turn has not taken yet counts as taken: %d", got)
	}
	close(release)
	for end := time.Now().Add(5 * time.Second); log.last() != 201; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("a steered message counts once the turn took it: %d", log.last())
		}
	}
	_ = q.Close()
	if err := log.send(q, 202, "late"); err == nil || log.last() != 201 {
		t.Fatalf("a closed conversation took a message: %v, last %d", err, log.last())
	}
}
