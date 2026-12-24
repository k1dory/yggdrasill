package store_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// Messages race the end of the run on several replicas of one database, through both calls that
// take them, with the finish repeated on another replica: every accepted message is in exactly
// one run that starts afterwards, and a refused one is in none.
func TestAcceptedMessagesSurviveTheEndOfTheRun(t *testing.T) {
	url := lifecycleRound2Schema(t)
	var replicas []*orchestrator.Orchestrator
	var stores []store.Store
	for range 3 {
		st := lifecycleRound2Open(t, url)
		stores = append(stores, st)
		replicas = append(replicas, orchestrator.New(st, orchestrator.NewFakeRuntime(), nil, events.New(), orchestrator.Config{DefaultHarnessInput: "stream-json"}, nil))
	}
	ctx := t.Context()
	carried, separate := 0, 0
	for i := range 40 {
		sb := &model.Sandbox{ID: fmt.Sprintf("sb_race_%d", i), Name: "race", Slug: "dev", Tenant: "acme", Owner: "alice",
			Status: model.StatusRunning, CreatedAt: time.Now(), LastActivity: time.Now()}
		if err := stores[0].CreateSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		run, err := replicas[0].CreateRun(ctx, sb.ID, "task")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := replicas[0].NextRunFor(ctx, sb.ID, "1", time.Second); err != nil {
			t.Fatal(err)
		}
		accepted := map[string]bool{}
		var mu sync.Mutex
		var wg sync.WaitGroup
		start := make(chan struct{})
		for m := range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				time.Sleep(time.Duration(m) * time.Millisecond)
				text, o := fmt.Sprintf("<m%d>", m), replicas[m%3]
				var err error
				if m%2 == 0 {
					_, _, err = o.Say(ctx, sb.ID, text)
				} else if err = o.Input(ctx, sb.ID, run.ID, text); errors.Is(err, orchestrator.ErrConflict) {
					return // refused: the run is finished
				}
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				accepted[text] = true
				mu.Unlock()
			}()
		}
		for f := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				time.Sleep(3 * time.Millisecond)
				none := int64(0)
				if err := replicas[1+f].FinishRunResult(ctx, sb.ID, run.ID, orchestrator.RunResult{Attempt: 1, LastInput: &none}); err != nil {
					t.Error(err)
				}
			}()
		}
		close(start)
		wg.Wait()
		runs, err := stores[0].ListRuns(ctx, sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		delivered := ""
		for _, r := range runs {
			if r.ID == run.ID {
				if r.Status != model.RunDone {
					t.Fatalf("the run is %s", r.Status)
				}
				continue
			}
			delivered += r.Task
			separate++
			evs, err := stores[0].QueryEvents(ctx, store.Filter{SandboxID: sb.ID, RunID: r.ID, Types: []string{model.EventInput}})
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range evs {
				delivered += e.Data
			}
		}
		evs, err := stores[0].QueryEvents(ctx, store.Filter{SandboxID: sb.ID, RunID: run.ID, Types: []string{model.EventInput}})
		if err != nil {
			t.Fatal(err)
		}
		carried += len(evs)
		for m := range 6 {
			text, want := fmt.Sprintf("<m%d>", m), 0
			if accepted[text] {
				want = 1
			}
			if got := strings.Count(delivered, text); got != want {
				t.Fatalf("round %d: %s accepted %v, in %d of the next runs (%q)", i, text, accepted[text], got, delivered)
			}
		}
	}
	if carried == 0 || separate == 0 {
		t.Fatalf("the race was not exercised: %d messages before the finish, %d runs after it", carried, separate)
	}
}

// The settle, the next run and both events are one write.
func TestSettleQueuesTheNextRunOrNothing(t *testing.T) {
	body := func(t *testing.T, st store.Store) {
		ctx := t.Context()
		run := &model.Run{ID: "run_a", SandboxID: "sb", Tenant: "acme", Slug: "dev", Task: "t", Status: model.RunRunning, CreatedAt: time.Now()}
		if err := st.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		settle := func() error {
			_, err := st.SettleRunWithEvents(ctx, store.Settle{RunID: "run_a", From: []model.RunStatus{model.RunRunning}, To: model.RunDone, FinishedAt: time.Now(),
				Next:   []*model.Run{{ID: "run_b", SandboxID: "sb", Tenant: "acme", Slug: "dev", Task: "next", Status: model.RunQueued, CreatedAt: time.Now()}},
				Events: []*model.Event{{SandboxID: "sb", RunID: "run_a", Type: model.EventRunDone}, {SandboxID: "sb", RunID: "run_b", Type: model.EventRunQueued}}})
			return err
		}
		check := func(runs, events int) {
			t.Helper()
			rs, _ := st.ListRuns(ctx, "sb")
			evs, _ := st.QueryEvents(ctx, store.Filter{SandboxID: "sb"})
			if len(rs) != runs || len(evs) != events {
				t.Fatalf("%d runs, %d events; want %d, %d", len(rs), len(evs), runs, events)
			}
		}
		store.SetFaultHook(st, func(string) error { return errors.New("the replica died") })
		if settle() == nil {
			t.Fatal("the fault was not injected")
		}
		store.SetFaultHook(st, nil)
		check(1, 0)
		if err := settle(); err != nil {
			t.Fatal(err)
		}
		if err := settle(); !errors.Is(err, store.ErrConflict) {
			t.Fatalf("settled twice: %v", err)
		}
		check(2, 2)
	}
	t.Run("memory", func(t *testing.T) { body(t, store.NewMemory()) })
	t.Run("postgres", func(t *testing.T) { body(t, lifecycleRound2Postgres(t)) })
}
