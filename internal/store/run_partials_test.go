package store_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

func partialRun(t *testing.T, st store.Store) {
	t.Helper()
	now := time.Now()
	if err := st.CreateSandbox(t.Context(), &model.Sandbox{ID: "sb_p", Name: "p", Slug: "dev", Tenant: "acme", Owner: "alice", Status: model.StatusRunning, CreatedAt: now, LastActivity: now}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(t.Context(), &model.Run{ID: "run_p", SandboxID: "sb_p", Tenant: "acme", Slug: "dev", Task: "t", Status: model.RunRunning, CreatedAt: now, Attempt: 1}); err != nil {
		t.Fatal(err)
	}
}

// The draft of a run: what it is after each call, in both stores.
func checkRunPartials(t *testing.T, st store.Store) {
	partialRun(t, st)
	ctx := t.Context()
	put := func(key string, offset int, text string, refused bool) {
		t.Helper()
		err := st.PutRunPartial(ctx, &store.RunPartial{SandboxID: "sb_p", RunID: "run_p", MessageKey: key, Kind: "message", Text: text}, offset)
		if refused != errors.Is(err, store.ErrConflict) || !refused && err != nil {
			t.Fatalf("put %s at %d: %v", key, offset, err)
		}
	}
	is := func(key, text string, done bool) {
		t.Helper()
		d, err := st.RunPartialOf(ctx, "sb_p")
		if err != nil || d == nil || d.RunID != "run_p" || d.MessageKey != key || d.Text != text || d.Done != done {
			t.Fatalf("draft %+v (%v), want %s %q done %v", d, err, key, text, done)
		}
	}
	finish := func(keys ...string) {
		t.Helper()
		b := &store.OutputBatch{SandboxID: "sb_p", RunID: "run_p"}
		for _, k := range keys {
			b.Lines = append(b.Lines, store.OutputLine{Data: "{}", MessageKey: k})
		}
		if _, err := st.AppendRunOutput(ctx, b); err != nil {
			t.Fatal(err)
		}
	}
	if d, err := st.RunPartialOf(ctx, "sb_p"); d != nil || err != nil {
		t.Fatalf("a draft before any: %+v %v", d, err)
	}
	put("k1", 3, "x", true) // its beginning is not here
	put("k1", 0, "при", false)
	put("k1", 3, "вет", false)
	put("k1", 3, "вет", false) // the same call again
	is("k1", "привет", false)
	put("k1", 9, "x", true)
	put("k2", 2, "x", true) // another message starts at 0
	is("k1", "привет", false)
	put("k2", 0, "two", false)
	finish("k1") // its line comes after the next draft began
	is("k2", "two", false)
	finish("k2", "k3")
	is("k3", "", true)
	put("k3", 0, "late", true)
	put("k4", 0, "four", false)
	is("k4", "four", false)
	if _, err := st.SettleRunWithEvents(ctx, store.Settle{RunID: "run_p", To: model.RunDone, From: []model.RunStatus{model.RunRunning}}); err != nil {
		t.Fatal(err)
	}
	if d, err := st.RunPartialOf(ctx, "sb_p"); d != nil || err != nil {
		t.Fatalf("a draft of a run that is over: %+v %v", d, err)
	}
	if evs, _ := st.QueryEvents(ctx, store.Filter{SandboxID: "sb_p", Limit: 100}); slices.ContainsFunc(evs, func(e *model.Event) bool {
		return e.Type == model.EventRunPartial || strings.Contains(e.Data, "привет")
	}) {
		t.Fatal("a draft is in the event log")
	}
}

func TestRunPartialsMemory(t *testing.T) { checkRunPartials(t, store.NewMemory()) }

func TestRunPartialsPostgres(t *testing.T) { checkRunPartials(t, lifecycleRound2Postgres(t)) }

// Another replica hears of a draft, and the log's events still reach it in between.
func TestPostgresPartialsReachTheOtherReplicas(t *testing.T) {
	dsn := lifecycleRound2Schema(t)
	a, b := lifecycleRound2Open(t, dsn), lifecycleRound2Open(t, dsn)
	partialRun(t, a)
	ready, heard := make(chan struct{}), make(chan model.Event, 100)
	go b.ListenEvents(t.Context(), func() { close(ready) }, func(e *model.Event) { heard <- *e })
	<-ready
	want := func(typ string) {
		t.Helper()
		for {
			select {
			case e := <-heard:
				if e.Type == typ && e.SandboxID == "sb_p" {
					return
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("no %s", typ)
			}
		}
	}
	// The loop is ready before it listens; the first event says that it does.
	if _, err := a.AppendRunOutput(t.Context(), &store.OutputBatch{SandboxID: "sb_p", RunID: "run_p", Lines: []store.OutputLine{{Data: "one"}}}); err != nil {
		t.Fatal(err)
	}
	want(model.EventRunOutput)
	if err := a.PutRunPartial(t.Context(), &store.RunPartial{SandboxID: "sb_p", RunID: "run_p", MessageKey: "k1", Kind: "message", Text: "hel"}, 0); err != nil {
		t.Fatal(err)
	}
	want(model.EventRunPartial)
	if _, err := a.AppendRunOutput(t.Context(), &store.OutputBatch{SandboxID: "sb_p", RunID: "run_p", Lines: []store.OutputLine{{Data: "two"}}}); err != nil {
		t.Fatal(err)
	}
	want(model.EventRunOutput)
	if d, err := b.RunPartialOf(t.Context(), "sb_p"); err != nil || d == nil || d.Text != "hel" {
		t.Fatalf("%+v %v", d, err)
	}
}
