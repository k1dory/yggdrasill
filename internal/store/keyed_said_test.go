package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// A keyed message that joins a run and its note are one write: refused, neither is there; and a
// reservation that has a delivery takes no second one, from an attempt that did not see it either.
func TestKeyedSaidGoesWithItsDelivery(t *testing.T) {
	round2Contract(t, func(t *testing.T, s round2Store) {
		ctx := context.Background()
		sb := round2Sandbox("sb_keyed_said")
		if err := s.CreateSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		run := &model.Run{ID: "run_keyed_said", SandboxID: sb.ID, Tenant: sb.Tenant, Slug: sb.Slug, Task: "first",
			Status: model.RunQueued, CreatedAt: time.Now().UTC().Truncate(time.Microsecond)}
		if err := s.CreateRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		input := func(said *KeyedSaid) error {
			return s.AppendRunInput(ctx, &model.Event{SandboxID: sb.ID, RunID: run.ID, Type: model.EventInput, Data: "x"}, said)
		}
		task := func(said *KeyedSaid) error { _, err := s.AppendQueuedTask(ctx, run.ID, "+x", said, nil); return err }
		inputs, appended := 0, 0
		check := func(what, seed, note string) {
			t.Helper()
			evs, err := s.QueryEvents(ctx, Filter{SandboxID: sb.ID, Types: []string{model.EventInput}, Limit: 100})
			if err != nil {
				t.Fatal(err)
			}
			r, err := s.GetRun(ctx, run.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(evs) != inputs || len(r.Task) != len("first")+2*appended {
				t.Fatalf("%s: %d inputs, task %q; want %d and %d", what, len(evs), r.Task, inputs, appended)
			}
			if _, said, err := s.KeyedResult(ctx, seed); err != nil || said != note {
				t.Fatalf("%s: note %q %v, want %q", what, said, err, note)
			}
		}
		const note = `{"run":"run_keyed_said","how":"input"}`
		reserve := func(key string) string {
			t.Helper()
			rec, reserved, err := s.ReserveIdempotent(ctx, key, "h")
			if err != nil || !reserved {
				t.Fatalf("reserve: %v %v", reserved, err)
			}
			return rec.Seed
		}
		seedInput, seedTask, seedLate := reserve("k-input"), reserve("k-task"), reserve("k-late")

		if err := s.NoteKeyedSaid(ctx, seedInput, `{"run":"","files":["uploads/a"]}`); err != nil { // files only: no delivery yet
			t.Fatal(err)
		}
		if err := input(&KeyedSaid{Seed: seedInput, Note: note}); err != nil {
			t.Fatal(err)
		}
		inputs++
		check("input", seedInput, note)
		if err := task(&KeyedSaid{Seed: seedTask, Note: note}); err != nil {
			t.Fatal(err)
		}
		appended++
		check("append", seedTask, note)
		for _, seed := range []string{seedInput, seedTask} {
			for _, again := range []func(*KeyedSaid) error{input, task} {
				if err := again(&KeyedSaid{Seed: seed, Note: `{"run":"another"}`}); !errors.Is(err, ErrAlreadySaid) {
					t.Fatalf("second delivery: %v", err)
				}
				check("second delivery", seed, note)
			}
		}
		// An attempt that was slow to write its files does not erase what a later one delivered.
		if err := s.NoteKeyedSaid(ctx, seedInput, `{"run":"","files":["uploads/b"]}`); !errors.Is(err, ErrAlreadySaid) {
			t.Fatalf("files noted over a delivery: %v", err)
		}
		check("late files", seedInput, note)
		// A reservation that expired meanwhile records nothing and refuses nothing.
		if err := input(&KeyedSaid{Seed: "no-such-seed", Note: note}); err != nil {
			t.Fatal(err)
		}
		inputs++

		if _, err := s.ClaimRun(ctx, run.ID, time.Now(), "", RunStamp{}); err != nil {
			t.Fatal(err)
		}
		if err := task(&KeyedSaid{Seed: seedLate, Note: note}); !errors.Is(err, ErrConflict) {
			t.Fatalf("append to a claimed run: %v", err)
		}
		check("refused append", seedLate, "")
	})
}
