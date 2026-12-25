package orchestrator

import (
	"context"
	"errors"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// ChatInProgress is the chat of the sandbox's run while it runs (authz.Runs); "": no such run.
func (o *Orchestrator) ChatInProgress(ctx context.Context, sandboxID, runID string) (string, error) {
	r, err := o.Store.GetRun(ctx, runID)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return "", nil
	case err != nil:
		return "", err
	case r.SandboxID != sandboxID || r.Status != model.RunRunning:
		return "", nil
	case r.ChatID == "":
		return MainChat, nil
	}
	return r.ChatID, nil
}
