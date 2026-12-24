package orchestrator

import (
	"context"
	"time"

	"agent-sandbox/internal/store"
)

// One reconciler pass deletes at most pruneBatches batches of old events, so a long backlog never
// holds up the pass; once the old part of the log was walked it is walked again after pruneEvery.
const (
	pruneBatch   = 5000
	pruneBatches = 10
	pruneEvery   = time.Hour
)

// pruneState is where the walk over old events stands (this replica's, while it leads).
type pruneState struct {
	after int64
	next  time.Time
}

// pruneEvents deletes events older than Config.EventRetention (the reconciler calls it on the leader).
func (o *Orchestrator) pruneEvents(ctx context.Context) {
	p, ok := o.Store.(store.EventPruner)
	now := time.Now()
	o.mu.Lock()
	st := o.prune
	o.mu.Unlock()
	if !ok || o.Cfg.EventRetention <= 0 || now.Before(st.next) {
		return
	}
	total := 0
	for range pruneBatches {
		n, next, done, err := p.PruneEvents(ctx, now.Add(-o.Cfg.EventRetention), st.after, pruneBatch)
		if err != nil {
			o.Log.Error("delete old events", "component", "events", "kind", "prune", "err", err) // the next pass goes on from here
			break
		}
		total, st.after = total+n, next
		if done {
			st = pruneState{next: now.Add(pruneEvery)}
			break
		}
	}
	o.mu.Lock()
	o.prune = st
	o.mu.Unlock()
	if total > 0 {
		o.Log.Info("deleted old events", "count", total, "older_than", o.Cfg.EventRetention)
	}
}
