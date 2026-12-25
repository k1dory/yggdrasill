package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/model"
)

// Chats are a sandbox's conversations beside its main one, which has no record: a run or an event
// without a chat is of the main one. An event is of its run's chat, whoever writes it.
type Chats interface {
	// CreateChat adds a chat unless the sandbox has max already (ErrTooMany). ErrConflict when the
	// id exists, ErrNotFound when the sandbox does not.
	CreateChat(ctx context.Context, c *model.Chat, max int) error
	GetChat(ctx context.Context, sandboxID, id string) (*model.Chat, error)
	// ListChats is every chat of the sandbox, oldest first.
	ListChats(ctx context.Context, sandboxID string) ([]*model.Chat, error)
	RenameChat(ctx context.Context, sandboxID, id, title string) (*model.Chat, error)
	// LastSandboxEventID is the id of the sandbox's newest event, 0 without any: a reader of one
	// chat that found nothing up to it goes on from there.
	LastSandboxEventID(ctx context.Context, sandboxID string) (int64, error)
	// LastTurnLine is the last output line of the run before event id before that names its turn
	// (harness.Turn), "" without any.
	LastTurnLine(ctx context.Context, sandboxID, runID string, before int64) (string, error)
}

// turnField is how a line that names its turn has it. In a text the quotes would be escaped.
const turnField = `"turn":{"n":`

// ErrTooMany is returned when a bounded collection is full.
var ErrTooMany = errors.New("too many")

const chatCols = `id, sandbox_id, title, created_at`

// A deleted chat keeps its row, without title: its id is not taken again and a repeated delete
// finds it. To every read it is not there.

func scanChat(row pgx.Row) (*model.Chat, error) {
	var c model.Chat
	err := row.Scan(&c.ID, &c.SandboxID, &c.Title, &c.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func (p *Postgres) CreateChat(ctx context.Context, c *model.Chat, max int) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		// The sandbox's row keeps two creations from passing the limit together, and the sandbox
		// from going away meanwhile.
		var n int
		err := tx.QueryRow(ctx, `SELECT 1 FROM sandboxes WHERE id=$1 FOR NO KEY UPDATE`, c.SandboxID).Scan(&n)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if _, err := scanChat(tx.QueryRow(ctx, `SELECT `+chatCols+` FROM chats WHERE id=$1`, c.ID)); err == nil {
			return fmt.Errorf("%w: chat %s exists", ErrConflict, c.ID)
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM chats WHERE sandbox_id=$1 AND erased_at IS NULL`, c.SandboxID).Scan(&n); err != nil {
			return err
		}
		if n >= max {
			return ErrTooMany
		}
		_, err = tx.Exec(ctx, `INSERT INTO chats (`+chatCols+`) VALUES ($1,$2,$3,$4)`, c.ID, c.SandboxID, c.Title, c.CreatedAt)
		return err
	})
}

func (p *Postgres) GetChat(ctx context.Context, sandboxID, id string) (*model.Chat, error) {
	return scanChat(p.pool.QueryRow(ctx, `SELECT `+chatCols+` FROM chats WHERE id=$1 AND sandbox_id=$2 AND erased_at IS NULL`, id, sandboxID))
}

func (p *Postgres) ListChats(ctx context.Context, sandboxID string) ([]*model.Chat, error) {
	rows, err := p.pool.Query(ctx, `SELECT `+chatCols+` FROM chats WHERE sandbox_id=$1 AND erased_at IS NULL ORDER BY created_at, id`, sandboxID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*model.Chat, error) { return scanChat(row) })
}

func (p *Postgres) RenameChat(ctx context.Context, sandboxID, id, title string) (*model.Chat, error) {
	return scanChat(p.pool.QueryRow(ctx, `UPDATE chats SET title=$3 WHERE id=$1 AND sandbox_id=$2 AND erased_at IS NULL RETURNING `+chatCols, id, sandboxID, title))
}

func (p *Postgres) LastSandboxEventID(ctx context.Context, sandboxID string) (id int64, err error) {
	err = p.pool.QueryRow(ctx, `SELECT COALESCE(max(id), 0) FROM events WHERE sandbox_id=$1`, sandboxID).Scan(&id)
	return id, err
}

func (p *Postgres) LastTurnLine(ctx context.Context, sandboxID, runID string, before int64) (line string, err error) {
	err = p.pool.QueryRow(ctx, `SELECT data FROM events WHERE sandbox_id=$1 AND type=$2 AND run_id=$3 AND id < $4
		AND strpos(data, $5) > 0 ORDER BY id DESC LIMIT 1`, sandboxID, model.EventRunOutput, runID, before, turnField).Scan(&line)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return line, err
}

func (m *Memory) LastTurnLine(_ context.Context, sandboxID, runID string, before int64) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range slices.Backward(m.events) {
		if e.SandboxID == sandboxID && e.RunID == runID && e.Type == model.EventRunOutput && e.ID < before && strings.Contains(e.Data, turnField) {
			return e.Data, nil
		}
	}
	return "", nil
}

func (m *Memory) CreateChat(_ context.Context, c *model.Chat, max int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sandboxes[c.SandboxID]; !ok {
		return ErrNotFound
	}
	n := 0
	for _, have := range m.chats {
		if have.ID == c.ID {
			return fmt.Errorf("%w: chat %s exists", ErrConflict, c.ID)
		}
		if have.SandboxID == c.SandboxID && have.ErasedAt == nil {
			n++
		}
	}
	if n >= max {
		return ErrTooMany
	}
	m.chats = append(m.chats, *c)
	return nil
}

func (m *Memory) chatLocked(sandboxID, id string) *model.Chat {
	i := slices.IndexFunc(m.chats, func(c model.Chat) bool { return c.ID == id && c.SandboxID == sandboxID })
	if i < 0 {
		return nil
	}
	return &m.chats[i]
}

func (m *Memory) GetChat(_ context.Context, sandboxID, id string) (*model.Chat, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.chatLocked(sandboxID, id)
	if c == nil || c.ErasedAt != nil {
		return nil, ErrNotFound
	}
	out := *c
	return &out, nil
}

func (m *Memory) ListChats(_ context.Context, sandboxID string) (out []*model.Chat, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, c := range m.chats {
		if c.SandboxID == sandboxID && c.ErasedAt == nil {
			out = append(out, &c)
		}
	}
	return out, nil
}

func (m *Memory) RenameChat(_ context.Context, sandboxID, id, title string) (*model.Chat, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.chatLocked(sandboxID, id)
	if c == nil || c.ErasedAt != nil {
		return nil, ErrNotFound
	}
	c.Title = title
	out := *c
	return &out, nil
}

func (m *Memory) LastSandboxEventID(_ context.Context, sandboxID string) (id int64, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.events {
		if e.SandboxID == sandboxID {
			id = max(id, e.ID)
		}
	}
	return id, nil
}

// inRunsChatLocked puts e in the chat of its run, as the events table's trigger does.
func (m *Memory) inRunsChatLocked(e *model.Event) {
	if r := m.runs[e.RunID]; r != nil {
		e.ChatID = r.ChatID
		if r.ErasedAt != nil {
			e.Data = ""
			if e.Type == model.EventEgressOK || e.Type == model.EventEgressDen {
				e.Data = "{}"
			}
		}
	}
}
