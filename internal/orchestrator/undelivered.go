package orchestrator

import (
	"context"
	"errors"
	"strings"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// conversationLock names the lock, shared by every replica, under which a message is given to a
// run, a conversation is told to close and a run is settled.
func conversationLock(sandboxID string) string { return "sandbox:" + sandboxID }

// undeliveredID names the run that carries the messages run runID accepted and its harness never
// took. A run finishes once, so there is at most one, and the conversation tells it apart by its
// id: those messages are shown already.
func undeliveredID(runID string) string { return KeyedID("undelivered|"+runID, "run") }

// undelivered is the run to queue after runID for the messages sent to it past the input event
// lastInput, nil when there are none (or the run is settled, or its sandbox is going away). It
// is dated by the first of them: it runs before what was queued after that message.
func (o *Orchestrator) undelivered(ctx context.Context, sandboxID, runID string, lastInput int64) (*model.Run, error) {
	r, err := o.Store.GetRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	if r.SandboxID != sandboxID {
		return nil, store.ErrNotFound
	}
	if r.Status != model.RunQueued && r.Status != model.RunRunning {
		return nil, nil
	}
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if errors.Is(err, store.ErrNotFound) || err == nil && sb.Status == model.StatusDeleting {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var texts []string
	var at time.Time
	for {
		evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sandboxID, RunID: runID, Types: []string{model.EventInput}, AfterID: lastInput, Limit: 500})
		if err != nil {
			return nil, err
		}
		for _, e := range evs {
			if len(texts) == 0 {
				at = e.At
			}
			texts, lastInput = append(texts, e.Data), e.ID
		}
		if len(evs) < 500 {
			break
		}
	}
	if len(texts) == 0 {
		return nil, nil
	}
	if !at.After(r.CreatedAt) {
		at = r.CreatedAt.Add(time.Millisecond) // the clocks of two replicas: the next run is the later one
	}
	return &model.Run{ID: undeliveredID(runID), SandboxID: sandboxID, Tenant: r.Tenant, Slug: r.Slug, Task: joinMessages(texts),
		Status: model.RunQueued, CreatedAt: at, ResumeOf: runID, Session: r.Session, Mode: model.RunMessage}, nil
}

// joinMessages makes one message of several, their attached files listed together at its end,
// where the runner looks for them.
func joinMessages(texts []string) string {
	if len(texts) == 1 {
		return texts[0]
	}
	var bodies, files []string
	for _, t := range texts {
		body, attached := harness.SplitAttachments(t)
		bodies, files = append(bodies, body), append(files, attached...)
	}
	return harness.WithAttachments(strings.Join(bodies, "\n\n"), files)
}

// closing says whether the running run was told to close its conversation.
func (o *Orchestrator) closing(ctx context.Context, r *model.Run) (bool, error) {
	if r.Status != model.RunRunning {
		return false, nil
	}
	evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: r.SandboxID, RunID: r.ID, Types: []string{model.EventRunClose}, Limit: 1})
	return len(evs) > 0, err
}
