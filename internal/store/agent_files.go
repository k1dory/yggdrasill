package store

import (
	"context"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// AgentFiles is what deleted conversations left on the sandbox's volume: the agent's sessions and the
// attachments in uploads/. EraseChat records it with the deletion (the sessions by the triggers of
// migration step 21, so also one a cancelled run names later); the pod's runner erases it. It goes
// with the sandbox.
type AgentFiles interface {
	// AgentErasures is what is to be erased now, oldest first. What a conversation that was not
	// deleted uses is no longer to be erased: a session one of its runs has, a file one of its
	// messages names.
	AgentErasures(ctx context.Context, sandboxID string, limit int) ([]model.AgentErasure, error)
	HasAgentErasures(ctx context.Context, sandboxID string) (bool, error)
	// AgentErased: the runner has erased it. Again, or of another sandbox: nothing.
	AgentErased(ctx context.Context, sandboxID string, id int64) error
	// KeepFile takes a file back that is about to be written anew; was: it was to be erased.
	KeepFile(ctx context.Context, sandboxID, path string) (was bool, err error)
	EraseFile(ctx context.Context, sandboxID, path string) error
	// ChatUploads are the attachments in uploads/ the messages of a chat name.
	ChatUploads(ctx context.Context, sandboxID, chat string) ([]string, error)
}

const eraseFileSQL = `INSERT INTO agent_erasures (sandbox_id, kind, name)
	SELECT id, 'file', $2 FROM sandboxes WHERE id=$1 FOR KEY SHARE ON CONFLICT DO NOTHING`

// eraseUploadsTx records the attachments of the chat's messages, before they are deleted.
func eraseUploadsTx(ctx context.Context, tx pgx.Tx, sandboxID, chat string) error {
	files, err := chatUploads(ctx, tx, sandboxID, chat)
	if err != nil {
		return err
	}
	for _, f := range files {
		if _, err := tx.Exec(ctx, eraseFileSQL, sandboxID, f); err != nil {
			return err
		}
	}
	return nil
}

func (p *Postgres) ChatUploads(ctx context.Context, sandboxID, chat string) (files []string, err error) {
	return chatUploads(ctx, p.pool, sandboxID, chat)
}

func chatUploads(ctx context.Context, db interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, sandboxID, chat string) ([]string, error) {
	rows, err := db.Query(ctx, `SELECT task FROM runs WHERE sandbox_id=$1 AND chat_id=$2 AND erased_at IS NULL AND strpos(task, '/workspace/uploads/') > 0
		UNION ALL
		SELECT data FROM events WHERE sandbox_id=$1 AND chat_id=$2 AND run_id <> '' AND type='input' AND strpos(data, '/workspace/uploads/') > 0
		UNION ALL
		SELECT text FROM messages WHERE sandbox_id=$1 AND chat_id=$2 AND state='cancelled' AND strpos(text, '/workspace/uploads/') > 0`, sandboxID, chat)
	if err != nil {
		return nil, err
	}
	texts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return uploadsOf(texts), err
}

func uploadsOf(texts []string) (files []string) {
	for _, t := range texts {
		files = append(files, harness.AttachedUploads(t)...)
	}
	slices.Sort(files)
	return slices.Compact(files)
}

func (p *Postgres) AgentErasures(ctx context.Context, sandboxID string, limit int) (out []model.AgentErasure, err error) {
	err = pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM agent_erasures a WHERE sandbox_id=$1 AND (
			kind='session' AND EXISTS (SELECT 1 FROM runs r WHERE r.sandbox_id=$1 AND r.erased_at IS NULL AND r.session=a.name)
			OR kind='file' AND (
				EXISTS (SELECT 1 FROM runs r WHERE r.sandbox_id=$1 AND r.erased_at IS NULL AND strpos(r.task, a.name) > 0)
				OR EXISTS (SELECT 1 FROM events e JOIN runs r ON r.id=e.run_id
					WHERE e.sandbox_id=$1 AND e.type='input' AND r.erased_at IS NULL AND strpos(e.data, a.name) > 0)))`, sandboxID); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id, kind, name FROM agent_erasures WHERE sandbox_id=$1 ORDER BY id LIMIT $2`, sandboxID, limit)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[model.AgentErasure])
		return err
	})
	return out, err
}

func (p *Postgres) HasAgentErasures(ctx context.Context, sandboxID string) (has bool, err error) {
	err = p.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM agent_erasures WHERE sandbox_id=$1)`, sandboxID).Scan(&has)
	return has, err
}

func (p *Postgres) AgentErased(ctx context.Context, sandboxID string, id int64) error {
	_, err := p.pool.Exec(ctx, `DELETE FROM agent_erasures WHERE sandbox_id=$1 AND id=$2`, sandboxID, id)
	return err
}

func (p *Postgres) KeepFile(ctx context.Context, sandboxID, path string) (bool, error) {
	tag, err := p.pool.Exec(ctx, `DELETE FROM agent_erasures WHERE sandbox_id=$1 AND kind='file' AND name=$2`, sandboxID, path)
	return tag.RowsAffected() > 0, err
}

func (p *Postgres) EraseFile(ctx context.Context, sandboxID, path string) error {
	_, err := p.pool.Exec(ctx, eraseFileSQL, sandboxID, path)
	return err
}

// memAgentErasure is a row of agent_erasures.
type memAgentErasure struct {
	sandbox string
	model.AgentErasure
}

func (m *Memory) eraseAgentLocked(sandboxID, kind, name string) {
	if m.sandboxes[sandboxID] == nil || name == "" || slices.ContainsFunc(m.agentFiles, func(a memAgentErasure) bool {
		return a.sandbox == sandboxID && a.Kind == kind && a.Name == name
	}) {
		return
	}
	m.nextErase++
	m.agentFiles = append(m.agentFiles, memAgentErasure{sandboxID, model.AgentErasure{ID: m.nextErase, Kind: kind, Name: name}})
}

func (m *Memory) dropAgentLocked(sandboxID string, drop func(model.AgentErasure) bool) (dropped bool) {
	n := len(m.agentFiles)
	m.agentFiles = slices.DeleteFunc(m.agentFiles, func(a memAgentErasure) bool { return a.sandbox == sandboxID && drop(a.AgentErasure) })
	return len(m.agentFiles) < n
}

func (m *Memory) eraseUploadsLocked(sandboxID, chat string) {
	for _, f := range m.chatUploadsLocked(sandboxID, chat) {
		m.eraseAgentLocked(sandboxID, model.EraseFile, f)
	}
}

func (m *Memory) ChatUploads(_ context.Context, sandboxID, chat string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.chatUploadsLocked(sandboxID, chat), nil
}

func (m *Memory) chatUploadsLocked(sandboxID, chat string) []string {
	var texts []string
	for _, r := range m.runsOf(sandboxID) {
		if r.ChatID == chat && r.ErasedAt == nil {
			texts = append(texts, r.Task)
		}
	}
	for _, e := range m.events {
		if e.SandboxID == sandboxID && e.ChatID == chat && e.RunID != "" && e.Type == model.EventInput {
			texts = append(texts, e.Data)
		}
	}
	for _, s := range m.messages {
		if s.SandboxID == sandboxID && s.ChatID == chat && s.State == model.MessageCancelled {
			texts = append(texts, s.Text)
		}
	}
	return uploadsOf(texts)
}

func (m *Memory) AgentErasures(_ context.Context, sandboxID string, limit int) (out []model.AgentErasure, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	live := m.runsOf(sandboxID)
	live = slices.DeleteFunc(live, func(r *model.Run) bool { return r.ErasedAt != nil })
	m.dropAgentLocked(sandboxID, func(a model.AgentErasure) bool {
		if a.Kind == model.EraseSession {
			return slices.ContainsFunc(live, func(r *model.Run) bool { return r.Session == a.Name })
		}
		return slices.ContainsFunc(live, func(r *model.Run) bool { return strings.Contains(r.Task, a.Name) }) ||
			slices.ContainsFunc(m.events, func(e *model.Event) bool {
				return e.SandboxID == sandboxID && e.Type == model.EventInput && strings.Contains(e.Data, a.Name) &&
					slices.ContainsFunc(live, func(r *model.Run) bool { return r.ID == e.RunID })
			})
	})
	for _, a := range m.agentFiles {
		if a.sandbox == sandboxID && len(out) < limit {
			out = append(out, a.AgentErasure)
		}
	}
	return out, nil
}

func (m *Memory) HasAgentErasures(_ context.Context, sandboxID string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.ContainsFunc(m.agentFiles, func(a memAgentErasure) bool { return a.sandbox == sandboxID }), nil
}

func (m *Memory) AgentErased(_ context.Context, sandboxID string, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dropAgentLocked(sandboxID, func(a model.AgentErasure) bool { return a.ID == id })
	return nil
}

func (m *Memory) KeepFile(_ context.Context, sandboxID, path string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.dropAgentLocked(sandboxID, func(a model.AgentErasure) bool { return a.Kind == model.EraseFile && a.Name == path }), nil
}

func (m *Memory) EraseFile(_ context.Context, sandboxID, path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eraseAgentLocked(sandboxID, model.EraseFile, path)
	return nil
}
