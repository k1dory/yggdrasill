package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/model"
)

// RunPartials is the text an agent is writing now, one draft per run, overwritten in place. It is
// not part of the event log: the finished message comes there whole, under the same key, and a
// lost draft loses nothing.
type RunPartials interface {
	// PutRunPartial makes the run's draft p: its first offset characters (code points) as stored,
	// then p.Text. Another MessageKey, or offset 0, starts a new draft. The replicas' listeners hear of
	// it (model.EventRunPartial). ErrConflict when the stored draft is shorter than offset (it was
	// lost: send it from 0) or the message is finished (AppendRunOutput stored its line).
	PutRunPartial(ctx context.Context, p *RunPartial, offset int) error
	// RunPartialOf is the draft of the sandbox's running run, nil when there is none.
	RunPartialOf(ctx context.Context, sandboxID string) (*RunPartial, error)
}

// RunPartial is a message being written, or (Done) the last one finished.
type RunPartial struct {
	SandboxID  string
	RunID      string
	MessageKey string
	Kind       string // harness.DraftMessage or DraftThought
	Text       string
	Done       bool
	at         time.Time
}

// partialsChannel carries the id of a sandbox whose draft changed. Not eventsChannel: a replica of
// an older release takes any notification there for an event.
const partialsChannel = "agent_sandbox_partials"

// partialTTL is how long the draft of a run nobody writes any more is kept.
const partialTTL = time.Hour

func (p *Postgres) PutRunPartial(ctx context.Context, d *RunPartial, offset int) error {
	// The commit waits for no disk: the table is unlogged, and a notifying commit holds back every
	// other one that notifies (the events').
	var stored bool
	err := p.pool.QueryRow(ctx, `WITH put AS (
			INSERT INTO run_partials AS p (run_id, sandbox_id, message_key, kind, text, done, updated_at)
			SELECT $1, $2, $3, $4, $5, false, now() WHERE $6::int = 0 OR EXISTS (SELECT 1 FROM run_partials WHERE run_id=$1)
			ON CONFLICT (run_id) DO UPDATE SET message_key=EXCLUDED.message_key, kind=EXCLUDED.kind, done=false, updated_at=now(),
				text = CASE WHEN p.message_key = EXCLUDED.message_key THEN left(p.text, $6::int) ELSE '' END || EXCLUDED.text
			WHERE CASE WHEN p.message_key = EXCLUDED.message_key THEN NOT p.done AND length(p.text) >= $6::int ELSE $6::int = 0 END
			RETURNING sandbox_id)
		SELECT count(*) > 0 FROM put, pg_notify('`+partialsChannel+`', sandbox_id), set_config('synchronous_commit', 'off', true)`,
		d.RunID, d.SandboxID, d.MessageKey, d.Kind, d.Text, offset).Scan(&stored)
	if err != nil {
		return err
	}
	if !stored {
		return errPartialGap
	}
	if offset == 0 {
		_, _ = p.pool.Exec(ctx, `DELETE FROM run_partials WHERE updated_at < now() - $1::interval`, partialTTL.String())
	}
	return nil
}

var errPartialGap = fmt.Errorf("%w: the draft is not there up to this offset, or its message is finished", ErrConflict)

func (p *Postgres) RunPartialOf(ctx context.Context, sandboxID string) (*RunPartial, error) {
	d := &RunPartial{SandboxID: sandboxID}
	err := p.pool.QueryRow(ctx, `SELECT p.run_id, p.message_key, p.kind, p.text, p.done FROM run_partials p JOIN runs r ON r.id = p.run_id
		WHERE p.sandbox_id=$1 AND r.status=$2 ORDER BY p.updated_at DESC LIMIT 1`, sandboxID, model.RunRunning).
		Scan(&d.RunID, &d.MessageKey, &d.Kind, &d.Text, &d.Done)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return d, nil
}

// batchMessages are the keys of the messages a batch finishes, in order.
func batchMessages(lines []OutputLine) (keys []string) {
	for _, l := range lines {
		if l.MessageKey != "" {
			keys = append(keys, l.MessageKey)
		}
	}
	return keys
}

// finishPartialsTx ends the drafts of the messages stored in this transaction. The draft of a later
// message, which may be here before the line of the one before it, stays. What remains says that the
// last one is finished, so a late draft of it is refused.
func finishPartialsTx(ctx context.Context, tx pgx.Tx, sandboxID, runID string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO run_partials AS p (run_id, sandbox_id, message_key, kind, text, done, updated_at) VALUES ($1, $2, $3, '', '', true, now())
		ON CONFLICT (run_id) DO UPDATE SET message_key=EXCLUDED.message_key, text='', done=true, updated_at=now()
		WHERE p.done OR p.message_key = ANY($4)`, runID, sandboxID, keys[len(keys)-1], keys)
	return err
}

func (m *Memory) PutRunPartial(_ context.Context, d *RunPartial, offset int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.runs[d.RunID]; r != nil && r.ErasedAt != nil {
		return errPartialGap
	}
	now := time.Now()
	for id, old := range m.partials {
		if old.at.Before(now.Add(-partialTTL)) {
			delete(m.partials, id)
		}
	}
	var kept []rune
	if old, ok := m.partials[d.RunID]; ok && old.MessageKey == d.MessageKey {
		if old.Done {
			return errPartialGap
		}
		kept = []rune(old.Text)
	}
	if offset > len(kept) {
		return errPartialGap
	}
	next := *d
	next.Text, next.Done, next.at = string(kept[:offset])+d.Text, false, now
	if m.partials == nil {
		m.partials = map[string]RunPartial{}
	}
	m.partials[d.RunID] = next
	return nil
}

func (m *Memory) RunPartialOf(_ context.Context, sandboxID string) (*RunPartial, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var last *RunPartial
	for id, d := range m.partials {
		if r, ok := m.runs[id]; ok && d.SandboxID == sandboxID && r.Status == model.RunRunning && (last == nil || last.at.Before(d.at)) {
			last = &d
		}
	}
	return last, nil
}

func (m *Memory) finishPartialsLocked(sandboxID, runID string, keys []string) {
	if len(keys) == 0 {
		return
	}
	old, ok := m.partials[runID]
	if ok && !old.Done {
		ours := false
		for _, k := range keys {
			ours = ours || k == old.MessageKey
		}
		if !ours {
			return
		}
	}
	if m.partials == nil {
		m.partials = map[string]RunPartial{}
	}
	m.partials[runID] = RunPartial{SandboxID: sandboxID, RunID: runID, MessageKey: keys[len(keys)-1], Kind: old.Kind, Done: true, at: time.Now()}
}
