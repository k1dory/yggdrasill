package orchestrator

import (
	"context"
	"strings"
	"time"

	"agent-sandbox/internal/model"
)

// agentErasuresPage is how much the runner is told to erase at a time; it asks until nothing is left.
const agentErasuresPage = 100

// AgentErasures is what the runner of the sandbox's pod is to erase of deleted conversations.
func (o *Orchestrator) AgentErasures(ctx context.Context, sandboxID string) ([]model.AgentErasure, error) {
	return o.Store.AgentErasures(ctx, sandboxID, agentErasuresPage)
}

// keepWritten is called before a file is written. One that a deleted conversation left is not to be
// erased any more: the runner would erase the new one. undo is for a write that failed.
func (o *Orchestrator) keepWritten(ctx context.Context, sandboxID, path string) (undo func(), err error) {
	if !strings.HasPrefix(path, model.UploadsDir) {
		return func() {}, nil
	}
	was, err := o.Store.KeepFile(ctx, sandboxID, path)
	if err != nil || !was {
		return func() {}, err
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := o.Store.EraseFile(ctx, sandboxID, path); err != nil {
			o.Log.Error("a deleted conversation's file stays in the workspace", "component", "events", "kind", "erase", "sandbox_id", sandboxID, "err", err)
		}
	}, nil
}
