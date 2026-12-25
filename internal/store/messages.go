package store

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/model"
)

// Messages is where every message of a person is (model.SentMessage). A message is stored with the
// event that brings it (model.Event.Message), moves in the transaction that moves its run, and
// everything that decides about it holds that run's row: it is taken, carried on or cancelled, never
// two of them.
type Messages interface {
	GetMessage(ctx context.Context, sandboxID, id string) (*model.SentMessage, error)
	// MessagesOfTurns are the messages shown by these events of the sandbox, by event.
	MessagesOfTurns(ctx context.Context, sandboxID string, turns []int64) (map[int64]*model.SentMessage, error)
	// RunMessages are the messages the run carries, in order.
	RunMessages(ctx context.Context, runID string) ([]*model.SentMessage, error)
	// WaitingMessages is how many messages of the chat no agent has got yet.
	WaitingMessages(ctx context.Context, sandboxID, chat string) (int, error)
	// RecallMessage takes a waiting message back, or has its runner asked for it.
	RecallMessage(ctx context.Context, q Recall) (Recalled, error)
	// AnswerRecall is the runner's answer: done, the agent will not get the message. Again: nothing.
	AnswerRecall(ctx context.Context, runID string, event int64, done bool, line RecallLine) ([]*model.Event, error)
}

// RecallLine is what the conversation of the run says of a message taken back; turns are the events
// that show it.
type RecallLine func(runID string, turns []int64) *model.Event

// Recall asks for a message back.
type Recall struct {
	SandboxID, MessageID string
	Holds                bool // the harness's runner holds messages until the agent is free
	// Without is task, joined of the texts, without the i-th; false: it cannot be told.
	Without func(task string, texts []string, i int) (string, bool)
	Line    RecallLine
}

// Recalled is the outcome of a RecallMessage.
type Recalled struct {
	State string // of the message now; model.MessageRecalled: the runner is asked
	// Whole: the message is all its queued run has to do. Nothing was done: settle the run.
	Whole    bool
	Outdated bool // the runner that holds it does not give messages back
	Joined   bool // it waits in a task it cannot be told apart in: only the run can be cancelled
	RunID    string
	TurnID   int64
	Events   []*model.Event
}

// MessageOutcome is what became of the messages of a settled run that did not go on with a run of
// Settle.Next, by their input events. One that waits and is not named was taken; in a run that never
// started, it is cancelled when the run was and failed otherwise.
type MessageOutcome struct {
	Failed, Cancelled []int64
}

// handedSQL: the runner has got the message m of the run r, and is of a release that does not say what
// its harness took. It passes messages on at once, so such a one waits no more; whether the agent has
// it is known no better when the run is stopped (MessageOutcome.Failed).
const handedSQL = `(m.event_id > 0 AND r.status = 'running' AND r.input_taken IS NULL AND NOT r.recalls_input AND m.event_id <= r.input_offered)`

func (m *Memory) handedLocked(s *model.SentMessage) bool {
	r := m.runs[s.RunID]
	return r != nil && s.EventID > 0 && r.Status == model.RunRunning && r.InputTaken == nil && !m.recalls[r.ID] && r.InputOffered != nil && s.EventID <= *r.InputOffered
}

// shownSQL reads messages with the state a client is told.
const shownSQL = `SELECT m.id, m.sandbox_id, m.chat_id, m.run_id, m.event_id, m.turn_id,
	CASE WHEN m.state = 'waiting' AND ` + handedSQL + ` THEN 'taken' ELSE m.state END, m.text, m.client, m.created_at
	FROM messages m LEFT JOIN runs r ON r.id = m.run_id`

func (m *Memory) shownLocked(s *model.SentMessage) *model.SentMessage {
	c := copyMessage(s)
	if c.State == model.MessageWaiting && m.handedLocked(s) {
		c.State = model.MessageTaken
	}
	return c
}

const messageCols = `id, sandbox_id, chat_id, run_id, event_id, turn_id, state, text, client, created_at`

func scanMessage(row pgx.CollectableRow) (*model.SentMessage, error) {
	s := &model.SentMessage{}
	return s, row.Scan(&s.ID, &s.SandboxID, &s.ChatID, &s.RunID, &s.EventID, &s.TurnID, &s.State, &s.Text, &s.Client, &s.CreatedAt)
}

// eventMessage is where the message an event brings is: a run's first one in its task.
func eventMessage(e *model.Event) (event, turn int64) {
	if e.Type == model.EventInput {
		return e.ID, e.ID
	}
	return 0, e.ID
}

func insertEventMessageTx(ctx context.Context, tx pgx.Tx, e *model.Event) error {
	if e.Message == nil {
		return nil
	}
	event, turn := eventMessage(e)
	return insertMessageTx(ctx, tx, e.Message, e.RunID, event, turn)
}

func insertMessageTx(ctx context.Context, tx pgx.Tx, s *model.SentMessage, runID string, event, turn int64) error {
	_, err := tx.Exec(ctx, `INSERT INTO messages (`+messageCols+`) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		s.ID, s.SandboxID, s.ChatID, runID, event, turn, model.MessageWaiting, s.Text, s.Client, s.CreatedAt)
	return err
}

func (p *Postgres) GetMessage(ctx context.Context, sandboxID, id string) (*model.SentMessage, error) {
	rows, _ := p.pool.Query(ctx, shownSQL+` WHERE m.id=$1 AND m.sandbox_id=$2`, id, sandboxID)
	s, err := pgx.CollectExactlyOneRow(rows, scanMessage)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return s, err
}

func (p *Postgres) MessagesOfTurns(ctx context.Context, sandboxID string, turns []int64) (map[int64]*model.SentMessage, error) {
	rows, _ := p.pool.Query(ctx, shownSQL+` WHERE m.sandbox_id=$1 AND m.turn_id = ANY($2)`, sandboxID, turns)
	list, err := pgx.CollectRows(rows, scanMessage)
	out := make(map[int64]*model.SentMessage, len(list))
	for _, s := range list {
		out[s.TurnID] = s
	}
	return out, err
}

func (p *Postgres) RunMessages(ctx context.Context, runID string) ([]*model.SentMessage, error) {
	return runMessages(ctx, p.pool, runID)
}

func runMessages(ctx context.Context, db interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, runID string) ([]*model.SentMessage, error) {
	rows, _ := db.Query(ctx, `SELECT `+messageCols+` FROM messages WHERE run_id=$1 ORDER BY event_id, created_at, id`, runID)
	return pgx.CollectRows(rows, scanMessage)
}

func (p *Postgres) WaitingMessages(ctx context.Context, sandboxID, chat string) (n int, err error) {
	// The run's status: a replica of an older release settles a run and leaves its messages as they are.
	err = p.pool.QueryRow(ctx, `SELECT count(*) FROM messages m JOIN runs r ON r.id = m.run_id
		WHERE m.sandbox_id=$1 AND m.chat_id=$2 AND m.state IN ('waiting', 'recalled') AND r.status IN ('queued', 'running')
		AND `+handedSQL+` IS NOT TRUE`, sandboxID, chat).Scan(&n)
	return n, err
}

// errMoved: the message went to another run between two reads.
var errMoved = errors.New("the message moved")

func (p *Postgres) RecallMessage(ctx context.Context, q Recall) (out Recalled, err error) {
	for range 10 {
		err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
			out = Recalled{}
			var runID string
			err := tx.QueryRow(ctx, `SELECT run_id FROM messages WHERE id=$1 AND sandbox_id=$2`, q.MessageID, q.SandboxID).Scan(&runID)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			// The run first, as every writer that moves its messages.
			r, err := scanRun(tx.QueryRow(ctx, `SELECT `+runCols+` FROM runs WHERE id=$1 FOR UPDATE`, runID))
			if err != nil {
				return err
			}
			var recalls bool
			if err := tx.QueryRow(ctx, `SELECT recalls_input FROM runs WHERE id=$1`, runID).Scan(&recalls); err != nil {
				return err
			}
			list, err := runMessages(ctx, tx, runID)
			if err != nil {
				return err
			}
			d, ok := q.decide(r, recalls, list)
			if !ok {
				return errMoved
			}
			out = d.Recalled
			for _, s := range d.changed {
				if _, err := tx.Exec(ctx, `UPDATE messages SET state=$2, turn_id=$3 WHERE id=$1`, s.ID, s.State, s.TurnID); err != nil {
					return err
				}
			}
			if d.task != nil {
				if _, err := tx.Exec(ctx, `UPDATE runs SET task=$2 WHERE id=$1`, runID, *d.task); err != nil {
					return err
				}
			}
			return insertEventsTx(ctx, tx, r.Tenant, r.Slug, out.Events)
		})
		if !errors.Is(err, errMoved) {
			return out, err
		}
	}
	return out, err
}

type recallPlan struct {
	Recalled
	task    *string // the run's task without the message
	changed []*model.SentMessage
}

// decide is what becomes of the message in run r, which carries list; false: it is not there.
func (q *Recall) decide(r *model.Run, recalls bool, list []*model.SentMessage) (d recallPlan, ok bool) {
	i := slices.IndexFunc(list, func(s *model.SentMessage) bool { return s.ID == q.MessageID })
	if i < 0 {
		return d, false
	}
	s := list[i]
	d.State, d.RunID, d.TurnID = s.State, r.ID, s.TurnID
	if s.State != model.MessageWaiting {
		return d, true
	}
	cancel := func() {
		s.State, d.State = model.MessageCancelled, model.MessageCancelled
		d.changed = append(d.changed, s)
		var turns []int64
		if s.TurnID > 0 {
			turns = []int64{s.TurnID}
		}
		d.Events = []*model.Event{q.Line(r.ID, turns)}
	}
	switch {
	case r.Status != model.RunQueued && r.Status != model.RunRunning:
		d.State = model.MessageFailed // settled by a replica of an older release
	case s.EventID > 0 && r.InputOffered != nil && s.EventID > *r.InputOffered:
		cancel()
	case s.EventID > 0 && !q.Holds:
		d.State = model.MessageTaken // written to the harness: nobody can take it back
	case s.EventID > 0 && !recalls:
		d.Outdated = true
	case s.EventID > 0:
		s.State, d.State = model.MessageRecalled, model.MessageRecalled
		d.changed = append(d.changed, s)
		d.Events = []*model.Event{{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRecall, Data: strconv.FormatInt(s.EventID, 10)}}
	default:
		var in []*model.SentMessage // what of the task is known
		for _, o := range list {
			if o.EventID == 0 && o.State == model.MessageWaiting {
				in = append(in, o)
			}
		}
		if len(in) == 1 && r.Task == s.Text {
			d.Whole = true
			return d, true
		}
		texts, at := make([]string, len(in)), slices.Index(in, s)
		for i, o := range in {
			texts[i] = o.Text
		}
		task, ok := q.Without(r.Task, texts, at)
		if !ok {
			d.Joined = true
			return d, true
		}
		d.task = &task
		cancel()
		if at == 0 && len(in) > 1 && s.TurnID > 0 && in[1].TurnID == 0 {
			// The turn shows the task as it is now: it is the next message's.
			in[1].TurnID, s.TurnID = s.TurnID, 0
			d.changed = append(d.changed, in[1])
			d.Events = []*model.Event{q.Line(r.ID, nil)}
		}
	}
	return d, true
}

func (p *Postgres) AnswerRecall(ctx context.Context, runID string, event int64, done bool, line RecallLine) (evs []*model.Event, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		evs = nil
		var tenant, slug string
		err := tx.QueryRow(ctx, `SELECT tenant, slug FROM runs WHERE id=$1 FOR UPDATE`, runID).Scan(&tenant, &slug)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		state := model.MessageTaken
		if done {
			state = model.MessageCancelled
		}
		tag, err := tx.Exec(ctx, `UPDATE messages SET state=$3 WHERE run_id=$1 AND event_id=$2 AND state='recalled'`, runID, event, state)
		if err != nil || tag.RowsAffected() == 0 || !done {
			return err
		}
		evs = []*model.Event{line(runID, []int64{event})}
		return insertEventsTx(ctx, tx, tenant, slug, evs)
	})
	return evs, err
}

// settleMessagesTx moves the messages of the run being settled: to the runs that go on with them, or to
// what became of them.
func settleMessagesTx(ctx context.Context, tx pgx.Tx, s *Settle) error {
	for _, next := range s.Next {
		if _, err := tx.Exec(ctx, `UPDATE messages m SET run_id=$2, event_id=0, text=e.data FROM events e
			WHERE m.run_id=$1 AND m.event_id = ANY($3) AND e.id = m.event_id AND m.state='waiting'`, s.RunID, next.ID, next.Carries); err != nil {
			return err
		}
	}
	o := s.outcome()
	_, err := tx.Exec(ctx, `UPDATE messages SET text='', state = CASE
			WHEN event_id = ANY($2) THEN 'failed'
			WHEN event_id = ANY($3) THEN 'cancelled'
			WHEN event_id = 0 AND $4 THEN 'cancelled'
			WHEN event_id = 0 OR state = 'recalled' THEN 'failed'
			ELSE 'taken' END
		WHERE run_id=$1 AND state IN ('waiting', 'recalled')`, s.RunID, o.Failed, o.Cancelled, s.To == model.RunCancelled)
	return err
}

func (s *Settle) outcome() MessageOutcome {
	if s.Messages == nil {
		return MessageOutcome{}
	}
	return *s.Messages
}

func (m *Memory) addEventMessageLocked(e *model.Event) {
	event, turn := eventMessage(e)
	m.addMessageLocked(e.Message, e.RunID, event, turn)
}

func (m *Memory) addMessageLocked(s *model.SentMessage, runID string, event, turn int64) {
	if s == nil {
		return
	}
	if m.messages == nil {
		m.messages = map[string]*model.SentMessage{}
	}
	c := *s
	c.State, c.RunID, c.EventID, c.TurnID = model.MessageWaiting, runID, event, turn
	m.messages[c.ID] = &c
}

func (m *Memory) runMessagesLocked(runID string) (out []*model.SentMessage) {
	for _, s := range m.messages {
		if s.RunID == runID {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b *model.SentMessage) int {
		return cmp.Or(cmp.Compare(a.EventID, b.EventID), a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
	})
	return out
}

// moveMessagesLocked puts the waiting messages of the run that which picks into state.
func (m *Memory) moveMessagesLocked(runID string, which func(*model.SentMessage) bool, state string) {
	for _, s := range m.runMessagesLocked(runID) {
		if s.State == model.MessageWaiting && which(s) {
			s.State, s.Text = state, ""
		}
	}
}

func (m *Memory) claimMessagesLocked(runID string, stamp RunStamp) {
	if m.recalls == nil {
		m.recalls = map[string]bool{}
	}
	m.recalls[runID] = stamp.RecallsInput
	m.moveMessagesLocked(runID, func(s *model.SentMessage) bool { return s.EventID == 0 }, model.MessageTaken)
}

func (m *Memory) cancelledLocked(runID string, event int64) bool {
	return slices.ContainsFunc(m.runMessagesLocked(runID), func(s *model.SentMessage) bool {
		return s.EventID == event && s.State == model.MessageCancelled
	})
}

func (m *Memory) dropMessagesLocked(runID string) {
	for _, s := range m.runMessagesLocked(runID) {
		delete(m.messages, s.ID)
	}
}

func (m *Memory) settleMessagesLocked(s *Settle) {
	data := map[int64]string{}
	for _, e := range m.events {
		if e.RunID == s.RunID && e.Type == model.EventInput {
			data[e.ID] = e.Data
		}
	}
	o := s.outcome()
	for _, msg := range m.runMessagesLocked(s.RunID) {
		if msg.State != model.MessageWaiting && msg.State != model.MessageRecalled {
			continue
		}
		if i := slices.IndexFunc(s.Next, func(r *model.Run) bool { return slices.Contains(r.Carries, msg.EventID) }); i >= 0 && msg.State == model.MessageWaiting {
			msg.RunID, msg.Text, msg.EventID = s.Next[i].ID, data[msg.EventID], 0
			continue
		}
		msg.Text = ""
		switch {
		case slices.Contains(o.Failed, msg.EventID):
			msg.State = model.MessageFailed
		case slices.Contains(o.Cancelled, msg.EventID), msg.EventID == 0 && s.To == model.RunCancelled:
			msg.State = model.MessageCancelled
		case msg.EventID == 0 || msg.State == model.MessageRecalled:
			msg.State = model.MessageFailed
		default:
			msg.State = model.MessageTaken
		}
	}
}

func copyMessage(s *model.SentMessage) *model.SentMessage { c := *s; return &c }

func (m *Memory) GetMessage(_ context.Context, sandboxID, id string) (*model.SentMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.messages[id]
	if s == nil || s.SandboxID != sandboxID {
		return nil, ErrNotFound
	}
	return m.shownLocked(s), nil
}

func (m *Memory) MessagesOfTurns(_ context.Context, sandboxID string, turns []int64) (map[int64]*model.SentMessage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[int64]*model.SentMessage{}
	for _, s := range m.messages {
		if s.SandboxID == sandboxID && s.TurnID > 0 && slices.Contains(turns, s.TurnID) {
			out[s.TurnID] = m.shownLocked(s)
		}
	}
	return out, nil
}

func (m *Memory) RunMessages(_ context.Context, runID string) (out []*model.SentMessage, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.runMessagesLocked(runID) {
		out = append(out, copyMessage(s))
	}
	return out, nil
}

func (m *Memory) WaitingMessages(_ context.Context, sandboxID, chat string) (n int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.messages {
		if s.SandboxID == sandboxID && s.ChatID == chat && (s.State == model.MessageWaiting || s.State == model.MessageRecalled) && !m.handedLocked(s) {
			n++
		}
	}
	return n, nil
}

func (m *Memory) RecallMessage(_ context.Context, q Recall) (Recalled, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.messages[q.MessageID]
	if s == nil || s.SandboxID != q.SandboxID {
		return Recalled{}, ErrNotFound
	}
	r := m.runs[s.RunID]
	if r == nil {
		return Recalled{}, ErrNotFound
	}
	d, _ := q.decide(r, m.recalls[r.ID], m.runMessagesLocked(r.ID)) // changes the messages themselves
	if d.task != nil {
		r.Task = *d.task
	}
	for _, e := range d.Events {
		e.Tenant, e.Slug = r.Tenant, r.Slug
		m.appendEventLocked(e)
	}
	return d.Recalled, nil
}

func (m *Memory) AnswerRecall(_ context.Context, runID string, event int64, done bool, line RecallLine) ([]*model.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.runs[runID]
	if r == nil {
		return nil, ErrNotFound
	}
	for _, s := range m.runMessagesLocked(runID) {
		if s.EventID != event || s.State != model.MessageRecalled {
			continue
		}
		if !done {
			s.State = model.MessageTaken
			return nil, nil
		}
		s.State = model.MessageCancelled
		e := line(runID, []int64{event})
		e.Tenant, e.Slug = r.Tenant, r.Slug
		m.appendEventLocked(e)
		return []*model.Event{e}, nil
	}
	return nil, nil
}
