package store

import (
	"cmp"
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// ChatList reads the chats of many sandboxes. The main chat of a sandbox is in it with an empty id,
// also before anything was said; the chats of a sandbox being deleted are not.
type ChatList interface {
	QueryChats(ctx context.Context, f ChatFilter) ([]*model.ChatState, error)
}

// ChatFilter selects chats, the latest activity first. Empty fields match everything.
type ChatFilter struct {
	Tenant, Owner string
	Cursor        Cursor // the last chat of the page before (ChatCursor)
	Limit         int
}

// ChatCursor is the place of c in the list.
func ChatCursor(c *model.ChatState) Cursor {
	return Cursor{At: c.LastActivity, ID: c.SandboxID + "/" + c.ID}
}

func (p *Postgres) QueryChats(ctx context.Context, f ChatFilter) ([]*model.ChatState, error) {
	sql, args := chatListQuery(f)
	rows, err := p.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	asked := map[string]*model.ChatState{} // by the run in progress
	type seen struct {
		c               *model.ChatState
		sandbox         model.SandboxStatus
		running, queued bool
	}
	page, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (s seen, err error) {
		s.c = &model.ChatState{}
		var last, status, running string
		err = row.Scan(&s.c.SandboxID, &s.c.ID, &s.c.Title, &s.c.LastActivity, &s.sandbox, &last, &status, &running, &s.queued, &s.c.Waiting)
		if last != "" {
			s.c.LastRun = &model.ChatRun{ID: last, Status: model.RunStatus(status)}
		}
		if s.running = running != ""; s.running {
			asked[running] = s.c
		}
		return s, err
	})
	if err != nil {
		return nil, err
	}
	if err := p.pendingRequests(ctx, asked); err != nil {
		return nil, err
	}
	var out []*model.ChatState
	for _, s := range page {
		s.c.Settle(s.sandbox, s.running, s.queued)
		out = append(out, s.c)
	}
	return out, nil
}

func chatListQuery(f ChatFilter) (string, []any) {
	var conds []string
	var args []any
	add := func(c string, v any) {
		args = append(args, v)
		conds = append(conds, fmt.Sprintf(c, len(args)))
	}
	if f.Tenant != "" {
		add("a.tenant=$%d", f.Tenant)
	}
	if f.Owner != "" {
		add("a.owner=$%d", f.Owner)
	}
	if !f.Cursor.IsZero() {
		sandbox, chat, _ := strings.Cut(f.Cursor.ID, "/")
		args = append(args, f.Cursor.At, sandbox, chat)
		conds = append(conds, fmt.Sprintf("(a.last_activity, a.sandbox_id, a.chat_id) < ($%d, $%d, $%d)", len(args)-2, len(args)-1, len(args)))
	}
	conds = append(conds, "s.status <> 'deleting'")
	// The page first, along the index; what belongs to its chats is looked up after that.
	return `SELECT a.sandbox_id, a.chat_id, COALESCE(c.title, ''), a.last_activity, a.status,
			COALESCE(l.id, ''), COALESCE(l.status, ''),
			COALESCE((SELECT id FROM runs WHERE sandbox_id = a.sandbox_id AND chat_id = a.chat_id AND status = 'running' LIMIT 1), ''),
			EXISTS (SELECT 1 FROM runs WHERE sandbox_id = a.sandbox_id AND chat_id = a.chat_id AND status = 'queued'),
			(SELECT count(*) FROM messages m JOIN runs r ON r.id = m.run_id
				WHERE m.sandbox_id = a.sandbox_id AND m.chat_id = a.chat_id AND m.state IN ('waiting', 'recalled') AND r.status IN ('queued', 'running')
				AND ` + handedSQL + ` IS NOT TRUE)
		FROM (SELECT a.sandbox_id, a.chat_id, a.last_activity, a.last_run, s.status
			FROM chat_activity a JOIN sandboxes s ON s.id = a.sandbox_id
			WHERE ` + strings.Join(conds, " AND ") + `
			ORDER BY a.last_activity DESC, a.sandbox_id DESC, a.chat_id DESC` + limitClause(f.Limit, 100) + `) a
		LEFT JOIN LATERAL (SELECT title FROM chats WHERE id = a.chat_id LIMIT 1) c ON true
		LEFT JOIN LATERAL (SELECT id, status FROM runs WHERE id = a.last_run AND erased_at IS NULL LIMIT 1) l ON true
		ORDER BY a.last_activity DESC, a.sandbox_id DESC, a.chat_id DESC`, args
}

const requestsSQL = `SELECT run_id, COALESCE(substring(data from '"request":\{"request_id":"([^"]+)"'), ''), COALESCE(substring(data from '"request_id":"([^"]+)"'), '')
	FROM events WHERE run_id = ANY($1) AND type = 'run.output' AND data LIKE '{"type":"acp.request%' ORDER BY id`

// pendingRequests fills in what the agents of the runs in progress wait for. Only the ids are read:
// a request may carry whole diffs. A quote inside a string of the line is escaped, so the patterns
// match its own fields alone. The condition on type and data is that of the index events_requests.
func (p *Postgres) pendingRequests(ctx context.Context, asked map[string]*model.ChatState) error {
	if len(asked) == 0 {
		return nil
	}
	runs := make([]string, 0, len(asked))
	for run := range asked {
		runs = append(runs, run)
	}
	rows, err := p.pool.Query(ctx, requestsSQL, runs)
	if err != nil {
		return err
	}
	open := map[string][]string{}
	var run, asks, answered string
	if _, err := pgx.ForEachRow(rows, []any{&run, &asks, &answered}, func() error {
		open[run] = requestsOpen(open[run], asks, answered)
		return nil
	}); err != nil {
		return err
	}
	for run, ids := range open {
		if len(ids) > 0 {
			asked[run].PendingRequest = ids[0]
		}
	}
	return nil
}

// requestsOpen are the requests still open after one more line, the oldest first.
func requestsOpen(open []string, asks, answered string) []string {
	if asks != "" {
		return append(open, asks)
	}
	return slices.DeleteFunc(open, func(id string) bool { return id == answered })
}

var (
	requestAsked    = regexp.MustCompile(`"request":\{"request_id":"([^"]+)"`)
	requestAnswered = regexp.MustCompile(`"request_id":"([^"]+)"`)
)

func (m *Memory) QueryChats(_ context.Context, f ChatFilter) ([]*model.ChatState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*model.ChatState
	add := func(sb *model.Sandbox, chat, title string, created time.Time) {
		c := &model.ChatState{SandboxID: sb.ID, ID: chat, Title: title, LastActivity: created}
		m.chatStateLocked(sb, c)
		if at := ChatCursor(c); f.Cursor.IsZero() || compareChats(at, f.Cursor) < 0 {
			out = append(out, c)
		}
	}
	for _, sb := range m.sandboxes {
		if sb.Status == model.StatusDeleting || f.Tenant != "" && sb.Tenant != f.Tenant || f.Owner != "" && sb.Owner != f.Owner {
			continue
		}
		add(sb, "", "", sb.CreatedAt)
		for _, c := range m.chats {
			if c.SandboxID == sb.ID && c.ErasedAt == nil {
				add(sb, c.ID, c.Title, c.CreatedAt)
			}
		}
	}
	slices.SortFunc(out, func(a, b *model.ChatState) int { return compareChats(ChatCursor(b), ChatCursor(a)) })
	return out[:min(len(out), cmp.Or(f.Limit, 100))], nil
}

func compareChats(a, b Cursor) int { return cmp.Or(a.At.Compare(b.At), strings.Compare(a.ID, b.ID)) }

func (m *Memory) chatStateLocked(sb *model.Sandbox, c *model.ChatState) {
	seen := func(at time.Time) {
		if at.After(c.LastActivity) {
			c.LastActivity = at
		}
	}
	var last, running *model.Run
	queued := false
	for _, r := range m.runs {
		if r.SandboxID != sb.ID || r.ChatID != c.ID {
			continue
		}
		seen(r.CreatedAt)
		for _, at := range []*time.Time{r.StartedAt, r.FinishedAt} {
			if at != nil {
				seen(*at)
			}
		}
		if last == nil || cmp.Or(r.CreatedAt.Compare(last.CreatedAt), strings.Compare(r.ID, last.ID)) > 0 {
			last = r
		}
		switch r.Status {
		case model.RunRunning:
			running = r
		case model.RunQueued:
			queued = true
		}
	}
	if last != nil && last.ErasedAt == nil {
		c.LastRun = &model.ChatRun{ID: last.ID, Status: last.Status}
	}
	var open []string
	for _, e := range m.events {
		if e.SandboxID != sb.ID || e.ChatID != c.ID {
			continue
		}
		if e.Type == model.EventInput {
			seen(e.At)
		}
		if running == nil || e.RunID != running.ID || e.Type != model.EventRunOutput || !strings.HasPrefix(e.Data, `{"type":"`+harness.ACPRequest) {
			continue
		}
		id := func(re *regexp.Regexp) string {
			if m := re.FindStringSubmatch(e.Data); m != nil {
				return m[1]
			}
			return ""
		}
		open = requestsOpen(open, id(requestAsked), id(requestAnswered))
	}
	if len(open) > 0 {
		c.PendingRequest = open[0]
	}
	for _, s := range m.messages {
		if s.SandboxID == sb.ID && s.ChatID == c.ID && (s.State == model.MessageWaiting || s.State == model.MessageRecalled) && !m.handedLocked(s) {
			c.Waiting++
		}
	}
	c.Settle(sb.Status, running != nil, queued)
}
