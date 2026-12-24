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

// One replica takes messages, another hands them to the runner, a third puts the sandbox to sleep
// under them. Whatever the order, every message that was accepted was either handed to the runner
// or is in the next run, and none is in both.
func TestPostgresMessagesDuringAForcedSleep(t *testing.T) {
	for round := range 4 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			dsn := lifecycleRound2Schema(t)
			ctx := t.Context()
			rt := orchestrator.NewFakeRuntime()
			replica := func() *orchestrator.Orchestrator {
				return orchestrator.New(lifecycleRound2Open(t, dsn), rt, nil, events.New(), orchestrator.Config{StopTimeout: 10 * time.Second, DefaultHarnessInput: "stream-json"}, nil)
			}
			a, b, c := replica(), replica(), replica()
			now := time.Now()
			sb := &model.Sandbox{ID: "sb_carry", Name: "carry", Slug: "dev", Tenant: "acme", Owner: "alice", Status: model.StatusRunning, CreatedAt: now, LastActivity: now}
			if err := rt.EnsureVolume(ctx, sb); err != nil {
				t.Fatal(err)
			}
			sb.PodName, _ = rt.CreatePod(ctx, sb)
			if err := a.Store.CreateSandbox(ctx, sb); err != nil {
				t.Fatal(err)
			}
			run, err := a.CreateRun(ctx, sb.ID, "task")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := a.NextRun(ctx, sb.ID, time.Second); err != nil {
				t.Fatal(err)
			}

			stop := make(chan struct{})
			var wg sync.WaitGroup
			var accepted []string
			wg.Go(func() {
				for i := 0; ; i++ {
					text := fmt.Sprintf("<m%d>", i)
					err := a.Input(ctx, sb.ID, run.ID, text)
					if errors.Is(err, orchestrator.ErrConflict) || errors.Is(err, store.ErrConflict) {
						return // the run is over: refused, not lost
					}
					if err != nil {
						t.Error(err)
						return
					}
					accepted = append(accepted, text)
				}
			})
			handed := map[string]bool{}
			wg.Go(func() { // what the input poll does
				var after int64
				for {
					evs, err := b.Store.QueryEvents(ctx, store.Filter{SandboxID: sb.ID, RunID: run.ID, Types: []string{model.EventInput}, AfterID: after, Limit: 3})
					if err != nil {
						t.Error(err)
						return
					}
					if len(evs) == 0 {
						select {
						case <-stop:
							return
						default:
							continue
						}
					}
					after = evs[len(evs)-1].ID
					if err := b.Store.OfferRunInputs(ctx, run.ID, after); errors.Is(err, store.ErrConflict) {
						return
					} else if err != nil {
						t.Error(err)
						return
					}
					for _, e := range evs {
						handed[e.Data] = true
					}
				}
			})
			time.Sleep(time.Duration(20+round*14) * time.Millisecond)
			if _, err := c.Sleep(ctx, sb.ID, true); err != nil {
				t.Error(err)
			}
			close(stop)
			wg.Wait()

			carried := ""
			runs, err := a.Store.ListRuns(ctx, sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range runs {
				if r.ID != run.ID {
					carried += r.Task
				}
			}
			if len(accepted) == 0 {
				t.Fatal("nothing was sent")
			}
			for _, text := range accepted {
				if in := strings.Contains(carried, text); in == handed[text] {
					t.Errorf("%s: handed to the runner %v, in the next run %v", text, handed[text], in)
				}
			}
		})
	}
}
