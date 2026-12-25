package store

import (
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// A replica of the release before knows nothing of messages: its claim and the runner's word move them all
// the same, a run it settled holds no place in the queue, and what it erases goes.
func TestMessagesMoveWithTheRunsOfAnOlderReplica(t *testing.T) {
	p := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	ctx := t.Context()
	r := round2Run(t, p, "older")
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := p.pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`UPDATE runs SET status='queued', input_taken=NULL WHERE id=$1`, r.ID)
	task := &model.SentMessage{ID: "msg_task", SandboxID: r.SandboxID, Text: "+t", CreatedAt: time.Now()}
	if _, err := p.AppendQueuedTask(ctx, r.ID, "+t", nil, task); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, id := range []string{"msg_a", "msg_b"} {
		e := &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventInput, Data: id, Message: &model.SentMessage{ID: id, SandboxID: r.SandboxID, CreatedAt: time.Now()}}
		if err := p.AppendRunInput(ctx, e, nil); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.ID)
	}
	want := func(step string, waiting int, states ...string) {
		t.Helper()
		if n, err := p.WaitingMessages(ctx, r.SandboxID, ""); err != nil || n != waiting {
			t.Fatalf("%s: %d wait, want %d (%v)", step, n, waiting, err)
		}
		for i, id := range []string{"msg_task", "msg_a", "msg_b"} {
			if s, err := p.GetMessage(ctx, r.SandboxID, id); err != nil || s.State != states[i] {
				t.Fatalf("%s: %s %+v %v, want %s", step, id, s, err, states[i])
			}
		}
	}
	want("said", 3, "waiting", "waiting", "waiting")
	exec(`UPDATE runs SET status='running', attempt=attempt+1 WHERE id=$1`, r.ID)
	want("claimed", 2, "taken", "waiting", "waiting")
	exec(`UPDATE runs SET input_taken=$2 WHERE id=$1`, r.ID, ids[0])
	want("taken", 1, "taken", "taken", "waiting")
	exec(`UPDATE runs SET status='done' WHERE id=$1`, r.ID)
	want("settled", 0, "taken", "taken", "waiting")
	if got, err := p.RecallMessage(ctx, Recall{SandboxID: r.SandboxID, MessageID: "msg_b"}); err != nil || got.State != model.MessageFailed {
		t.Fatalf("cancelled in a settled run: %+v %v", got, err)
	}
	exec(`UPDATE runs SET task='', erased_at=now() WHERE id=$1`, r.ID)
	if s, err := p.GetMessage(ctx, r.SandboxID, "msg_a"); err != ErrNotFound {
		t.Fatalf("erased: %+v %v", s, err)
	}
}
