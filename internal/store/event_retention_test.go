package store_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

func TestPruneEventsKeepsWhatIsStillRead(t *testing.T) {
	body := func(t *testing.T, st store.Store) {
		ctx, now := t.Context(), time.Now()
		old, cutoff := now.Add(-48*time.Hour), now.Add(-24*time.Hour)
		if err := st.CreateSandbox(ctx, &model.Sandbox{ID: "live", Name: "n", Slug: "dev", Tenant: "acme", Owner: "a", Status: model.StatusSleeping, CreatedAt: old, LastActivity: old}); err != nil {
			t.Fatal(err)
		}
		for id, status := range map[string]model.RunStatus{"run_done": model.RunDone, "run_open": model.RunRunning} {
			if err := st.CreateRun(ctx, &model.Run{ID: id, SandboxID: "live", Task: "t", Status: status, CreatedAt: old}); err != nil {
				t.Fatal(err)
			}
		}
		ids := map[string]int64{}
		add := func(name, sandbox, run, typ string, at time.Time) {
			e := &model.Event{SandboxID: sandbox, Tenant: "acme", Slug: "dev", RunID: run, Type: typ, At: at}
			if err := st.AppendEvent(ctx, e); err != nil {
				t.Fatal(err)
			}
			ids[name] = e.ID
		}
		add("shown", "live", "run_done", model.EventRunOutput, old)
		add("egress", "live", "run_done", model.EventEgressOK, old)
		add("reply of an open run", "live", "run_open", model.EventReply, old)
		add("status", "live", "", model.EventStatus, old)
		add("gone output", "gone", "run_x", model.EventRunOutput, old)
		add("fresh egress", "live", "run_done", model.EventEgressOK, now)
		add("newest", "live", "run_done", model.EventEgressOK, old) // the clock of its replica is behind
		p := st.(store.EventPruner)
		var after int64
		deleted, batches := 0, 0
		for done := false; !done; batches++ {
			n, next, d, err := p.PruneEvents(ctx, cutoff, after, 2)
			if err != nil || n > 2 || batches > 10 {
				t.Fatalf("batch %d: deleted %d, %v", batches, n, err)
			}
			deleted, after, done = deleted+n, next, d
		}
		evs, err := st.QueryEvents(ctx, store.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		var left []int64
		for _, e := range evs {
			left = append(left, e.ID)
		}
		want := []int64{ids["shown"], ids["reply of an open run"], ids["status"], ids["fresh egress"], ids["newest"]}
		if deleted != 2 || batches < 3 || !slices.Equal(left, want) {
			t.Fatalf("deleted %d in %d batches, left %v, want %v", deleted, batches, left, want)
		}
		for _, c := range []struct {
			f    store.Filter
			want int64
		}{
			{store.Filter{}, ids["gone output"]},
			{store.Filter{SandboxID: "live"}, ids["egress"]},
			{store.Filter{SandboxID: "live", Types: []string{model.EventRunOutput}}, 0},
			{store.Filter{Tenant: "other"}, 0},
			{store.Filter{From: cutoff}, 0},
		} {
			if got, err := p.PrunedThrough(ctx, c.f); err != nil || got != c.want {
				t.Errorf("PrunedThrough(%+v) = %d, %v; want %d", c.f, got, err, c.want)
			}
		}
		add("after", "live", "", model.EventRollout, now)
		if ids["after"] <= ids["newest"] {
			t.Fatalf("ids went back: %v", fmt.Sprint(ids))
		}
	}
	t.Run("memory", func(t *testing.T) { body(t, store.NewMemory()) })
	t.Run("postgres", func(t *testing.T) { body(t, lifecycleRound2Postgres(t)) })
}
