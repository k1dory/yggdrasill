package store

import (
	"context"
	"slices"
	"time"

	"agent-sandbox/internal/model"
)

// EventPruner deletes old events in batches and remembers how far it got, so that a reader whose
// cursor is older than what was deleted is told so instead of silently missing events. Both
// stores implement it.
//
// Kept whatever their age: the conversation of a sandbox that still exists
// (model.ConversationEvents: its history is still shown), the events of an unfinished run (its
// runner reads them from the start), sandbox status changes (pod time is accounted from them)
// and the newest event (the log's head must not move back).
type EventPruner interface {
	// PruneEvents looks at the next batch events after id after and deletes those older than
	// before that need not be kept, recording the deletion in the same transaction. next is the
	// id to continue from; done says no event older than before is left beyond it.
	PruneEvents(ctx context.Context, before time.Time, after int64, batch int) (deleted int, next int64, done bool, err error)
	// PrunedThrough is the highest id deleted among the events f's tenant, slug, sandbox, types
	// and From select, 0 when none was. RunID is not looked at: with one, the answer may be
	// higher than what that run lost.
	PrunedThrough(ctx context.Context, f Filter) (int64, error)
}

var (
	_ EventPruner = (*Memory)(nil)
	_ EventPruner = (*Postgres)(nil)
)

// pruneSQL is one batch: the window is read by primary key, so a batch costs the same however
// much of the old log is kept.
const pruneSQL = `WITH win AS MATERIALIZED (
		SELECT id, at FROM events WHERE id > $1 ORDER BY id LIMIT $2
	), del AS (
		DELETE FROM events e USING win w
		WHERE e.id = w.id AND w.at < $3 AND e.type <> $4
			AND e.id < (SELECT max(id) FROM events)
			AND NOT (e.type = ANY($5) AND EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = e.sandbox_id))
			AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = e.run_id AND r.status IN ('queued', 'running'))
		RETURNING e.id, e.sandbox_id, e.tenant, e.slug, e.type, e.at
	), marks AS (
		INSERT INTO events_pruned (sandbox_id, type, tenant, slug, through_id, through_at)
		SELECT sandbox_id, type, max(tenant), max(slug), max(id), max(at) FROM del GROUP BY sandbox_id, type
		ON CONFLICT (sandbox_id, type) DO UPDATE SET
			through_id = GREATEST(events_pruned.through_id, EXCLUDED.through_id),
			through_at = GREATEST(events_pruned.through_at, EXCLUDED.through_at)
	)
	SELECT (SELECT count(*) FROM del), COALESCE((SELECT max(id) FROM win), $1), NOT EXISTS (SELECT 1 FROM win WHERE at < $3)`

func (p *Postgres) PruneEvents(ctx context.Context, before time.Time, after int64, batch int) (deleted int, next int64, done bool, err error) {
	err = p.pool.QueryRow(ctx, pruneSQL, after, batch, before, model.EventStatus, model.ConversationEvents).Scan(&deleted, &next, &done)
	return deleted, next, done, err
}

func (p *Postgres) PrunedThrough(ctx context.Context, f Filter) (int64, error) {
	w, args := Filter{Tenant: f.Tenant, Slug: f.Slug, SandboxID: f.SandboxID, Types: f.Types, From: f.From}.where("through_id", "through_at", true)
	var id int64
	err := p.pool.QueryRow(ctx, `SELECT COALESCE(max(through_id), 0) FROM events_pruned`+w, args...).Scan(&id)
	return id, err
}

type prunedKey struct{ sandbox, typ string }

type prunedMark struct {
	tenant, slug string
	id           int64
	at           time.Time
}

func (m *Memory) PruneEvents(_ context.Context, before time.Time, after int64, batch int) (deleted int, next int64, done bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	next, done = after, true
	seen := 0
	kept := make([]*model.Event, 0, len(m.events))
	for i, e := range m.events {
		if e.ID <= after || seen == batch {
			kept = append(kept, e)
			continue
		}
		seen++
		next = e.ID
		old := e.At.Before(before)
		done = done && !old
		run := m.runs[e.RunID]
		unfinished := run != nil && (run.Status == model.RunQueued || run.Status == model.RunRunning)
		shown := slices.Contains(model.ConversationEvents, e.Type) && m.sandboxes[e.SandboxID] != nil
		if !old || e.Type == model.EventStatus || i == len(m.events)-1 || shown || unfinished {
			kept = append(kept, e)
			continue
		}
		deleted++
		if m.pruned == nil {
			m.pruned = map[prunedKey]prunedMark{}
		}
		k := prunedKey{e.SandboxID, e.Type}
		mark := prunedMark{e.Tenant, e.Slug, e.ID, e.At}
		if prev := m.pruned[k]; prev.at.After(mark.at) {
			mark.at = prev.at
		}
		m.pruned[k] = mark
	}
	m.events = kept
	return deleted, next, done, nil
}

func (m *Memory) PrunedThrough(_ context.Context, f Filter) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f = Filter{Tenant: f.Tenant, Slug: f.Slug, SandboxID: f.SandboxID, Types: f.Types, From: f.From}
	var id int64
	for k, p := range m.pruned {
		if f.matchEvent(&model.Event{ID: p.id, SandboxID: k.sandbox, Tenant: p.tenant, Slug: p.slug, Type: k.typ, At: p.at}) {
			id = max(id, p.id)
		}
	}
	return id, nil
}
