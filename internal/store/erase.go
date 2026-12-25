package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"agent-sandbox/internal/model"
)

// Erasures delete what was said and keep what it cost. A conversation is given up in one short
// transaction: its runs lose their text and session, and from then on nothing with text is written
// for them, by any replica (migration step 19). Its events go afterwards, in batches, each its own
// transaction, so other writers of the event log are not held up; an erasure cut short is found
// again (PendingErasures).
//
// Kept: the runs with their usage, model, times and status, the number of requests their agents made
// (egress events, without address), and pod time (status events).
type Erasures interface {
	// EraseChat gives up what was said in the chat ("": the main one). drop: the chat goes too,
	// otherwise it stays, empty. ErrConflict (an *ActiveRunError) while a run of it is queued or
	// running, ErrNotFound without such a chat. The event says so to who reads the log; again on a
	// dropped chat: nil.
	EraseChat(ctx context.Context, sandboxID, chat string, drop bool) ([]*model.Event, error)
	// WantSandboxErasure records (or takes back, while the sandbox is not being deleted) that
	// DeleteSandbox is to give up every conversation of the sandbox.
	WantSandboxErasure(ctx context.Context, sandboxID string, want bool) error
	// DeletedSandboxTenant is the tenant a sandbox that is gone belonged to, by what is kept of it.
	// ErrNotFound: nothing is, or the sandbox exists.
	DeletedSandboxTenant(ctx context.Context, sandboxID string) (string, error)
	// EraseDeletedSandbox gives up every conversation of a sandbox that is gone, as DeleteSandbox does
	// when that is wanted; again: nil. ErrNotFound as for DeletedSandboxTenant.
	EraseDeletedSandbox(ctx context.Context, sandboxID string) ([]*model.Event, error)
	// PendingErasures are the ones with something left to delete, oldest first.
	PendingErasures(ctx context.Context, limit int) ([]Erasure, error)
	// EraseStep deletes the next batch events of e; done: nothing of it is left.
	EraseStep(ctx context.Context, e Erasure, batch int) (done bool, err error)
}

// Erasure is one conversation being deleted.
type Erasure struct {
	SandboxID string
	Chat      string // "": the main one, EveryChat: the whole sandbox
}

// EveryChat is the Erasure of a deleted sandbox.
const EveryChat = "*"

// ActiveRunError: the chat has a run that is not finished. It is an ErrConflict.
type ActiveRunError struct {
	RunID  string
	Status model.RunStatus
}

func (e *ActiveRunError) Error() string {
	return fmt.Sprintf("run %s of the chat is %s: cancel it or let it finish first", e.RunID, e.Status)
}

func (e *ActiveRunError) Is(target error) bool { return target == ErrConflict }

// erasedState is the SQLSTATE the triggers of step 19 refuse a run with: its conversation was deleted.
const erasedState = "ASE01"

func conversationErased(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == erasedState {
		return fmt.Errorf("%w: %s", ErrNotFound, pg.Message)
	}
	return err
}

// eraseLockSQL (exclusive) and its shared form in the triggers put every new run and draft of a
// sandbox before an erasure or after it.
const (
	eraseLockSQL       = `SELECT pg_advisory_xact_lock(hashtextextended('agent-sandbox:erase:' || $1, 0))`
	eraseLockSharedSQL = `SELECT pg_advisory_xact_lock_shared(hashtextextended('agent-sandbox:erase:' || $1, 0))`
)

func (p *Postgres) EraseChat(ctx context.Context, sandboxID, chat string, drop bool) (said []*model.Event, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, eraseLockSQL, sandboxID); err != nil {
			return err
		}
		if chat != "" {
			var gone bool
			err := tx.QueryRow(ctx, `SELECT erased_at IS NOT NULL FROM chats WHERE id=$1 AND sandbox_id=$2`, chat, sandboxID).Scan(&gone)
			if errors.Is(err, pgx.ErrNoRows) || err == nil && gone && !drop {
				return ErrNotFound
			}
			if err != nil || gone {
				return err
			}
		}
		var active ActiveRunError
		err := tx.QueryRow(ctx, `SELECT id, status FROM runs WHERE sandbox_id=$1 AND chat_id=$2 AND status IN ('queued', 'running')
			ORDER BY created_at LIMIT 1`, sandboxID, chat).Scan(&active.RunID, &active.Status)
		if err == nil {
			return &active
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err := eraseUploadsTx(ctx, tx, sandboxID, chat); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE runs SET task='', session='', erased_at=now() WHERE sandbox_id=$1 AND chat_id=$2 AND erased_at IS NULL`, sandboxID, chat); err != nil {
			return err
		}
		if chat != "" && drop {
			if _, err := tx.Exec(ctx, `UPDATE chats SET title='', erased_at=now() WHERE id=$1`, chat); err != nil {
				return err
			}
		}
		said, err = startErasureTx(ctx, tx, sandboxID, chat)
		return err
	})
	if err != nil {
		return nil, err
	}
	return said, nil
}

// startErasureTx appends the event that says so and makes everything before it due.
func startErasureTx(ctx context.Context, tx pgx.Tx, sandboxID, chat string) ([]*model.Event, error) {
	e := erasedEvent(sandboxID, chat)
	err := tx.QueryRow(ctx, `SELECT tenant, slug FROM sandboxes WHERE id=$1`, sandboxID).Scan(&e.Tenant, &e.Slug)
	if errors.Is(err, pgx.ErrNoRows) {
		e.Tenant, e.Slug, err = deletedSandbox(ctx, tx, sandboxID)
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}
	said := []*model.Event{e}
	if err := insertEventsTx(ctx, tx, e.Tenant, e.Slug, said); err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO erasures (sandbox_id, chat_id, through_id) VALUES ($1, $2, $3)
		ON CONFLICT (sandbox_id, chat_id) DO UPDATE SET through_id=EXCLUDED.through_id`, sandboxID, chat, e.ID)
	return said, err
}

func erasedEvent(sandboxID, chat string) *model.Event {
	if chat == "" {
		chat = "main"
	}
	return &model.Event{SandboxID: sandboxID, Type: model.EventChatErased, Data: chat}
}

func (p *Postgres) WantSandboxErasure(ctx context.Context, sandboxID string, want bool) error {
	sql := `INSERT INTO erasures (sandbox_id, chat_id) VALUES ($1, '*') ON CONFLICT DO NOTHING`
	if !want {
		sql = `DELETE FROM erasures WHERE sandbox_id=$1 AND chat_id='*' AND through_id=0
			AND EXISTS (SELECT 1 FROM sandboxes WHERE id=$1 AND status <> 'deleting')`
	}
	_, err := p.pool.Exec(ctx, sql, sandboxID)
	return err
}

func (p *Postgres) DeleteSandbox(ctx context.Context, id string) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		var erase bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM erasures WHERE sandbox_id=$1 AND chat_id='*')`, id).Scan(&erase); err != nil {
			return err
		}
		if erase {
			if _, err := tx.Exec(ctx, eraseLockSQL, id); err != nil {
				return err
			}
			if _, err := eraseSandboxTx(ctx, tx, id); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, `DELETE FROM sandboxes WHERE id=$1`, id)
		if err == nil && tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return err
	})
}

func eraseSandboxTx(ctx context.Context, tx pgx.Tx, id string) ([]*model.Event, error) {
	if _, err := tx.Exec(ctx, `UPDATE runs SET task='', session='', erased_at=now() WHERE sandbox_id=$1 AND erased_at IS NULL`, id); err != nil {
		return nil, err
	}
	return startErasureTx(ctx, tx, id, EveryChat)
}

func (p *Postgres) DeletedSandboxTenant(ctx context.Context, sandboxID string) (string, error) {
	tenant, _, err := deletedSandbox(ctx, p.pool, sandboxID)
	return tenant, err
}

// deletedSandbox reads whose a sandbox was from its runs, else from its first status change: both are
// always kept.
func deletedSandbox(ctx context.Context, db interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, id string) (tenant, slug string, err error) {
	err = db.QueryRow(ctx, `SELECT tenant, slug FROM (
			(SELECT 1 AS n, tenant, slug FROM runs WHERE sandbox_id=$1 LIMIT 1)
			UNION ALL
			(SELECT 2, tenant, slug FROM events WHERE sandbox_id=$1 AND type='status' ORDER BY id LIMIT 1)
		) kept WHERE NOT EXISTS (SELECT 1 FROM sandboxes WHERE id=$1) ORDER BY n LIMIT 1`, id).Scan(&tenant, &slug)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return tenant, slug, err
}

func (p *Postgres) EraseDeletedSandbox(ctx context.Context, id string) (said []*model.Event, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, eraseLockSQL, id); err != nil {
			return err
		}
		if _, _, err := deletedSandbox(ctx, tx, id); err != nil {
			return err
		}
		var erased bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM erasures WHERE sandbox_id=$1 AND chat_id='*' AND through_id > 0)`, id).Scan(&erased); err != nil || erased {
			return err
		}
		said, err = eraseSandboxTx(ctx, tx, id)
		return err
	})
	if err != nil {
		return nil, err
	}
	return said, nil
}

func (p *Postgres) PendingErasures(ctx context.Context, limit int) ([]Erasure, error) {
	rows, err := p.pool.Query(ctx, `SELECT sandbox_id, chat_id FROM erasures WHERE through_id > 0 AND done_at IS NULL ORDER BY requested_at LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Erasure])
}

func (p *Postgres) EraseStep(ctx context.Context, e Erasure, batch int) (done bool, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		// The row serialises the steps of two replicas: each goes on where the last one stopped.
		var after, through int64
		err := tx.QueryRow(ctx, `SELECT after_id, through_id FROM erasures WHERE sandbox_id=$1 AND chat_id=$2 AND through_id > 0 AND done_at IS NULL FOR UPDATE`,
			e.SandboxID, e.Chat).Scan(&after, &through)
		if errors.Is(err, pgx.ErrNoRows) {
			done = true
			return nil
		}
		if err != nil {
			return err
		}
		var n int
		err = tx.QueryRow(ctx, `WITH win AS MATERIALIZED (
				SELECT id, type FROM events WHERE sandbox_id=$1 AND id > $3 AND id < $4 AND type <> 'status'
					AND ($2 = '*' OR chat_id = $2 AND run_id <> '')
				ORDER BY id LIMIT $5
			), del AS (
				DELETE FROM events e USING win w WHERE e.id = w.id AND w.type NOT LIKE 'egress.%'
			), counted AS (
				UPDATE events e SET data='{}' FROM win w WHERE e.id = w.id AND w.type LIKE 'egress.%'
			)
			SELECT count(*), COALESCE(max(id), $3) FROM win`, e.SandboxID, e.Chat, after, through, batch).Scan(&n, &after)
		if err != nil {
			return err
		}
		if n == batch {
			_, err := tx.Exec(ctx, `UPDATE erasures SET after_id=$3 WHERE sandbox_id=$1 AND chat_id=$2`, e.SandboxID, e.Chat, after)
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM run_partials p USING runs r WHERE p.sandbox_id=$1 AND r.id = p.run_id AND r.erased_at IS NOT NULL`, e.SandboxID); err != nil {
			return err
		}
		if err := scrubIdempotentTx(ctx, tx, e); err != nil {
			return err
		}
		done = true
		if e.Chat == EveryChat { // kept: it refuses a run that comes late
			_, err = tx.Exec(ctx, `UPDATE erasures SET done_at=now() WHERE sandbox_id=$1 AND chat_id=$2`, e.SandboxID, e.Chat)
		} else {
			_, err = tx.Exec(ctx, `DELETE FROM erasures WHERE sandbox_id=$1 AND chat_id=$2`, e.SandboxID, e.Chat)
		}
		return err
	})
	return done && err == nil, err
}

// The stored answers of keyed requests repeat a run's task and a chat's title. They stay, without
// the text: a retry of the request is still answered and never run again.

// answeredAbout is what the stored answer of a keyed request under /v1/sandboxes/{id}/ is about.
func answeredAbout(key string, body []byte) (sandboxID, run, chat string) {
	_, path, ok := strings.Cut(key, "|POST /v1/sandboxes/")
	if !ok {
		return "", "", ""
	}
	sandboxID, _, ok = strings.Cut(path, "/")
	if !ok || len(body) == 0 {
		return "", "", ""
	}
	var a struct {
		ID  string `json:"id"`
		Run struct {
			ID string `json:"id"`
		} `json:"run"`
	}
	if json.Unmarshal(body, &a) != nil {
		return "", "", ""
	}
	switch {
	case a.Run.ID != "":
		return sandboxID, a.Run.ID, ""
	case strings.HasPrefix(a.ID, "run_"):
		return sandboxID, a.ID, ""
	case strings.HasPrefix(a.ID, "chat_"):
		return sandboxID, "", a.ID
	}
	return "", "", ""
}

// withoutText is the answer without what a person or the agent wrote.
func withoutText(body []byte) []byte {
	var a map[string]any
	if json.Unmarshal(body, &a) != nil {
		return nil
	}
	strip := func(m map[string]any) {
		for _, k := range []string{"task", "title"} {
			if _, ok := m[k]; ok {
				m[k] = ""
			}
		}
		delete(m, "session")
		delete(m, "settings")
		delete(m, "files")
	}
	strip(a)
	if run, ok := a["run"].(map[string]any); ok {
		strip(run)
	}
	out, _ := json.Marshal(a)
	return append(out, '\n')
}

func erasedTx(ctx context.Context, tx pgx.Tx, run, chat string) (erased bool, err error) {
	if run != "" {
		err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM runs WHERE id=$1 AND erased_at IS NOT NULL)`, run).Scan(&erased)
	} else {
		err = tx.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM chats WHERE id=$1 AND erased_at IS NULL)`, chat).Scan(&erased)
	}
	return erased, err
}

// withoutFiles is a keyed message's note (KeyedSaid) without the names of its attachments.
func withoutFiles(note string) string {
	var a map[string]any
	if json.Unmarshal([]byte(note), &a) != nil {
		return ""
	}
	delete(a, "files")
	out, _ := json.Marshal(a)
	return string(out)
}

func scrubIdempotentTx(ctx context.Context, tx pgx.Tx, e Erasure) error {
	if err := scrubSaidTx(ctx, tx, e); err != nil {
		return err
	}
	sandboxID := e.SandboxID
	rows, err := tx.Query(ctx, `SELECT key, body FROM idempotency WHERE status BETWEEN 200 AND 299 AND strpos(key, '|POST /v1/sandboxes/' || $1 || '/') > 0`, sandboxID)
	if err != nil {
		return err
	}
	type answer struct {
		Key  string
		Body []byte
	}
	answers, err := pgx.CollectRows(rows, pgx.RowToStructByPos[answer])
	if err != nil {
		return err
	}
	for _, a := range answers {
		_, run, chat := answeredAbout(a.Key, a.Body)
		if run == "" && chat == "" {
			continue
		}
		erased, err := erasedTx(ctx, tx, run, chat)
		if err != nil {
			return err
		}
		if erased {
			if _, err := tx.Exec(ctx, `UPDATE idempotency SET body=$2 WHERE key=$1`, a.Key, withoutText(a.Body)); err != nil {
				return err
			}
		}
	}
	return nil
}

// scrubSaidTx does the same for the notes of keyed messages, those of unfinished requests included. A
// note without a run (its message was not said) is of no chat that is known: it goes with the sandbox.
func scrubSaidTx(ctx context.Context, tx pgx.Tx, e Erasure) error {
	rows, err := tx.Query(ctx, `SELECT key, said FROM idempotency WHERE said <> '' AND strpos(key, '|POST /v1/sandboxes/' || $1 || '/') > 0 FOR UPDATE`, e.SandboxID)
	if err != nil {
		return err
	}
	type note struct{ Key, Said string }
	notes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[note])
	if err != nil {
		return err
	}
	for _, n := range notes {
		erased := e.Chat == EveryChat
		if run := saidRun(n.Said); run != "" && !erased {
			if erased, err = erasedTx(ctx, tx, run, ""); err != nil {
				return err
			}
		}
		if erased {
			if _, err := tx.Exec(ctx, `UPDATE idempotency SET said=$2 WHERE key=$1`, n.Key, withoutFiles(n.Said)); err != nil {
				return err
			}
		}
	}
	return nil
}

// putAnswer stores the answer of a keyed request about a run or a chat: without its text when that
// was deleted before the answer got here.
func (p *Postgres) putAnswer(ctx context.Context, rec *Idempotent, put func(pgExec, []byte) error) error {
	sandboxID, run, chat := answeredAbout(rec.Key, rec.Body)
	if run == "" && chat == "" {
		return put(p.pool, rec.Body)
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, eraseLockSharedSQL, sandboxID); err != nil {
			return err
		}
		erased, err := erasedTx(ctx, tx, run, chat)
		if err != nil {
			return err
		}
		if erased {
			return put(tx, withoutText(rec.Body))
		}
		return put(tx, rec.Body)
	})
}

// memErasure is a row of erasures.
type memErasure struct {
	after, through int64
	done           bool
}

func (m *Memory) EraseChat(_ context.Context, sandboxID, chat string, drop bool) ([]*model.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.chatLocked(sandboxID, chat)
	if chat != "" {
		if c == nil || c.ErasedAt != nil && !drop {
			return nil, ErrNotFound
		}
		if c.ErasedAt != nil {
			return nil, nil
		}
	}
	for _, r := range m.runsOf(sandboxID) {
		if r.ChatID == chat && (r.Status == model.RunQueued || r.Status == model.RunRunning) {
			return nil, &ActiveRunError{RunID: r.ID, Status: r.Status}
		}
	}
	now := time.Now()
	m.eraseUploadsLocked(sandboxID, chat)
	m.eraseRunsLocked(sandboxID, chat, now)
	if c != nil && drop {
		c.Title, c.ErasedAt = "", &now
	}
	return []*model.Event{m.startErasureLocked(sandboxID, chat)}, nil
}

func (m *Memory) eraseRunsLocked(sandboxID, chat string, now time.Time) {
	for _, r := range m.runs {
		if r.SandboxID == sandboxID && (chat == EveryChat || r.ChatID == chat) && r.ErasedAt == nil {
			m.eraseAgentLocked(sandboxID, model.EraseSession, r.Session)
			r.Task, r.Session, r.Settings, r.ErasedAt = "", "", nil, &now
			m.dropMessagesLocked(r.ID)
		}
	}
}

func (m *Memory) startErasureLocked(sandboxID, chat string) *model.Event {
	e := erasedEvent(sandboxID, chat)
	if sb := m.sandboxes[sandboxID]; sb != nil {
		e.Tenant, e.Slug = sb.Tenant, sb.Slug
	} else {
		e.Tenant, e.Slug, _ = m.deletedSandboxLocked(sandboxID)
	}
	m.appendEventLocked(e)
	k := Erasure{sandboxID, chat}
	if m.erasures == nil {
		m.erasures = map[Erasure]memErasure{}
	}
	m.erasures[k] = memErasure{after: m.erasures[k].after, through: e.ID}
	return e
}

func (m *Memory) WantSandboxErasure(_ context.Context, sandboxID string, want bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := Erasure{sandboxID, EveryChat}
	_, have := m.erasures[k]
	switch sb := m.sandboxes[sandboxID]; {
	case want && !have:
		if m.erasures == nil {
			m.erasures = map[Erasure]memErasure{}
		}
		m.erasures[k] = memErasure{}
	case !want && sb != nil && sb.Status != model.StatusDeleting:
		delete(m.erasures, k)
	}
	return nil
}

func (m *Memory) DeleteSandbox(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.sandboxes[id]; !ok {
		return ErrNotFound
	}
	if _, erase := m.erasures[Erasure{id, EveryChat}]; erase {
		m.eraseRunsLocked(id, EveryChat, time.Now())
		m.startErasureLocked(id, EveryChat)
	}
	delete(m.sandboxes, id)
	delete(m.services, id)
	m.dropAgentLocked(id, func(model.AgentErasure) bool { return true })
	m.chats = slices.DeleteFunc(m.chats, func(c model.Chat) bool { return c.SandboxID == id })
	return nil
}

func (m *Memory) DeletedSandboxTenant(_ context.Context, sandboxID string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tenant, _, err := m.deletedSandboxLocked(sandboxID)
	return tenant, err
}

func (m *Memory) deletedSandboxLocked(id string) (tenant, slug string, err error) {
	if m.sandboxes[id] != nil {
		return "", "", ErrNotFound
	}
	for _, r := range m.runs {
		if r.SandboxID == id {
			return r.Tenant, r.Slug, nil
		}
	}
	for _, e := range m.events {
		if e.SandboxID == id && e.Type == model.EventStatus {
			return e.Tenant, e.Slug, nil
		}
	}
	return "", "", ErrNotFound
}

func (m *Memory) EraseDeletedSandbox(_ context.Context, id string) ([]*model.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, _, err := m.deletedSandboxLocked(id); err != nil {
		return nil, err
	}
	if m.erasures[Erasure{id, EveryChat}].through > 0 {
		return nil, nil
	}
	m.eraseRunsLocked(id, EveryChat, time.Now())
	return []*model.Event{m.startErasureLocked(id, EveryChat)}, nil
}

func (m *Memory) PendingErasures(_ context.Context, limit int) (out []Erasure, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k, e := range m.erasures {
		if e.through > 0 && !e.done && len(out) < limit {
			out = append(out, k)
		}
	}
	return out, nil
}

func (m *Memory) EraseStep(_ context.Context, k Erasure, batch int) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	job, ok := m.erasures[k]
	if !ok || job.through == 0 || job.done {
		return true, nil
	}
	n := 0
	kept := make([]*model.Event, 0, len(m.events))
	for _, e := range m.events {
		due := e.SandboxID == k.SandboxID && e.ID > job.after && e.ID < job.through && e.Type != model.EventStatus &&
			(k.Chat == EveryChat || e.ChatID == k.Chat && e.RunID != "")
		if !due || n == batch {
			kept = append(kept, e)
			continue
		}
		n, job.after = n+1, e.ID
		if e.Type == model.EventEgressOK || e.Type == model.EventEgressDen {
			c := *e
			c.Data = "{}"
			kept = append(kept, &c)
		}
	}
	m.events = kept
	if n == batch {
		m.erasures[k] = job
		return false, nil
	}
	for id := range m.partials {
		if r := m.runs[id]; r != nil && r.SandboxID == k.SandboxID && r.ErasedAt != nil {
			delete(m.partials, id)
		}
	}
	for key, v := range m.idem {
		if strings.Contains(key, "|POST /v1/sandboxes/"+k.SandboxID+"/") {
			v.Body = m.answerLocked(key, v.Body)
			if r := m.runs[saidRun(v.keyedSaid)]; v.keyedSaid != "" && (k.Chat == EveryChat || r != nil && r.ErasedAt != nil) {
				v.keyedSaid = withoutFiles(v.keyedSaid)
			}
		}
	}
	if job.done = true; k.Chat == EveryChat {
		m.erasures[k] = job
	} else {
		delete(m.erasures, k)
	}
	return true, nil
}

// answerLocked is putAnswer's choice of body.
func (m *Memory) answerLocked(key string, body []byte) []byte {
	sandboxID, run, chat := answeredAbout(key, body)
	if run != "" {
		if r := m.runs[run]; r == nil || r.ErasedAt == nil {
			return body
		}
	} else if chat == "" {
		return body
	} else if c := m.chatLocked(sandboxID, chat); c != nil && c.ErasedAt == nil {
		return body
	}
	return withoutText(body)
}

// admitRunLocked is the trigger of step 19 on runs: r as it may be stored, or why not.
func (m *Memory) admitRunLocked(r *model.Run) error {
	if e, ok := m.erasures[Erasure{r.SandboxID, EveryChat}]; ok && e.through > 0 {
		return fmt.Errorf("%w: the sandbox and its conversation were deleted", ErrNotFound)
	}
	if c := m.chatLocked(r.SandboxID, r.ChatID); c != nil && c.ErasedAt != nil {
		return fmt.Errorf("%w: the chat was deleted", ErrNotFound)
	}
	if before := m.runs[r.ResumeOf]; before != nil && before.ErasedAt != nil {
		if r.Mode == model.RunResume {
			return fmt.Errorf("%w: the conversation to resume was deleted", ErrNotFound)
		}
		r.ResumeOf, r.Session = "", ""
	}
	return nil
}
