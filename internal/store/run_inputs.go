package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/model"
)

// RunInputs is how far the messages sent to a run have got: recorded, handed to its runner, taken
// by its harness. All of it is decided on the run's row, so a message is never accepted by a run
// that is being settled, and a runner is never handed one that a settle gave to the next run.
type RunInputs interface {
	// AppendRunInput appends e, an input event of the run e.RunID, while the run is queued or
	// running; ErrConflict otherwise, ErrNotFound when it is absent. said, when not nil, is
	// recorded in the same transaction (see KeyedSaid).
	AppendRunInput(ctx context.Context, e *model.Event, said *KeyedSaid) error
	// OfferRunInputs records, before they are handed to the runner, that input events up to id
	// through are. ErrConflict when the run is settled: its messages are not to be handed out.
	OfferRunInputs(ctx context.Context, runID string, through int64) error
	// TakeRunInputs records that the harness took the input events up to id last.
	TakeRunInputs(ctx context.Context, runID string, last int64) error
}

func raised(p *int64, to int64) *int64 {
	if p != nil && *p >= to {
		return p
	}
	return &to
}

func (p *Postgres) AppendRunInput(ctx context.Context, e *model.Event, said *KeyedSaid) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := noteSaidTx(ctx, tx, said, ""); err != nil {
			return err
		}
		var tenant, slug string
		var status model.RunStatus
		// FOR SHARE: a settle of the run waits for this commit, or this waits for the settle's.
		err := tx.QueryRow(ctx, `SELECT tenant, slug, status FROM runs WHERE id=$1 FOR SHARE`, e.RunID).Scan(&tenant, &slug, &status)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if status != model.RunQueued && status != model.RunRunning {
			return fmt.Errorf("%w: run is %s", ErrConflict, status)
		}
		return insertEventsTx(ctx, tx, tenant, slug, []*model.Event{e})
	})
}

func (p *Postgres) OfferRunInputs(ctx context.Context, runID string, through int64) error {
	tag, err := p.pool.Exec(ctx, `UPDATE runs SET input_offered = GREATEST(input_offered, $2) WHERE id=$1 AND status IN ($3, $4)`,
		runID, through, model.RunQueued, model.RunRunning)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return err
}

func (p *Postgres) TakeRunInputs(ctx context.Context, runID string, last int64) error {
	_, err := p.pool.Exec(ctx, `UPDATE runs SET input_taken = GREATEST(input_taken, $2) WHERE id=$1`, runID, last)
	return err
}

// noteSaidTx records a keyed message's delivery in the transaction that makes it (see KeyedSaid).
// over is the run whose note it may replace. It comes first in the transaction: the events lock, taken later, is not held while this waits for the row.
func noteSaidTx(ctx context.Context, tx pgx.Tx, said *KeyedSaid, over string) error {
	if said == nil {
		return nil
	}
	var note string
	err := tx.QueryRow(ctx, `SELECT said FROM idempotency WHERE seed=$1 AND seed <> '' FOR UPDATE`, said.Seed).Scan(&note)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if run := saidRun(note); run != "" && run != over {
		return ErrAlreadySaid
	}
	_, err = tx.Exec(ctx, `UPDATE idempotency SET said=$2 WHERE seed=$1 AND seed <> ''`, said.Seed, said.Note)
	return err
}

// inputNotTakenTx is the run's input past what its harness took, in the settle's transaction: the run's
// row is locked, so no message is on its way to it.
func inputNotTakenTx(ctx context.Context, tx pgx.Tx, r *model.Run) ([]*model.Event, error) {
	rows, err := tx.Query(ctx, `SELECT id, data, at, model FROM events WHERE sandbox_id=$1 AND type=$2 AND run_id=$3 AND id > $4
		AND NOT EXISTS (SELECT 1 FROM messages m WHERE m.run_id=$3 AND m.event_id=events.id AND m.state='cancelled') ORDER BY id`,
		r.SandboxID, model.EventInput, r.ID, *raised(r.InputTaken, 0))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*model.Event, error) {
		e := &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventInput}
		return e, row.Scan(&e.ID, &e.Data, &e.At, &e.Model)
	})
}

func (m *Memory) AppendRunInput(_ context.Context, e *model.Event, said *KeyedSaid) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[e.RunID]
	if !ok {
		return ErrNotFound
	}
	if r.Status != model.RunQueued && r.Status != model.RunRunning {
		return fmt.Errorf("%w: run is %s", ErrConflict, r.Status)
	}
	if err := m.noteSaidLocked(said, ""); err != nil {
		return err
	}
	if e.Tenant == "" && e.Slug == "" {
		e.Tenant, e.Slug = r.Tenant, r.Slug
	}
	m.appendEventLocked(e)
	return nil
}

// noteSaidLocked is noteSaidTx: the last thing that can refuse the delivery, made under the same m.mu.
func (m *Memory) noteSaidLocked(said *KeyedSaid, over string) error {
	if said == nil {
		return nil
	}
	v := m.idemBySeed(said.Seed)
	if v == nil {
		return nil
	}
	if run := saidRun(v.keyedSaid); run != "" && run != over {
		return ErrAlreadySaid
	}
	v.keyedSaid = said.Note
	return nil
}

func (m *Memory) OfferRunInputs(_ context.Context, runID string, through int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[runID]
	if !ok || r.Status != model.RunQueued && r.Status != model.RunRunning {
		return ErrConflict
	}
	r.InputOffered = raised(r.InputOffered, through)
	return nil
}

func (m *Memory) TakeRunInputs(_ context.Context, runID string, last int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.runs[runID]; ok {
		r.InputTaken = raised(r.InputTaken, last)
		m.moveMessagesLocked(r.ID, func(s *model.SentMessage) bool { return s.EventID > 0 && s.EventID <= last }, model.MessageTaken)
	}
	return nil
}

func (m *Memory) inputNotTakenLocked(r *model.Run) (out []*model.Event) {
	for _, e := range m.events {
		if e.ID > *raised(r.InputTaken, 0) && e.RunID == r.ID && e.SandboxID == r.SandboxID && e.Type == model.EventInput && !m.cancelledLocked(r.ID, e.ID) {
			c := *e
			out = append(out, &c)
		}
	}
	return out
}
