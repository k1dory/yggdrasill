package orchestrator

import (
	"context"
	"errors"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// resumedID names the run that continues runID after a rollout interrupted it: there is one at most.
func resumedID(runID string) string { return KeyedID("resumed|"+runID, "run") }

// interruptRun cancels the running run r for a rollout, queues the run that continues it (resume)
// behind the messages r never took, and moves the sandbox to stopping, in one write. Whoever dies
// after that, the continuation is there: the reconciler finishes the stop, and a sandbox asleep with
// work that came after the stop began is started (owedStart). An error means nothing was changed.
//
// Under claimLock: no claim that saw the sandbox running is still under way when the run is queued.
func (o *Orchestrator) interruptRun(ctx context.Context, r *model.Run, resume bool) (sb *model.Sandbox, resumeID string, err error) {
	done := false
	err = o.Store.WithTenantLock(ctx, claimLock(r.SandboxID), func(ctx context.Context) error {
		if sb, err = o.Store.GetSandbox(ctx, r.SandboxID); err != nil {
			return err
		}
		now := time.Now().Truncate(time.Microsecond) // as the store keeps it
		settle := store.Settle{RunID: r.ID, From: []model.RunStatus{model.RunRunning}, To: model.RunCancelled, ExitCode: r.ExitCode, FinishedAt: now,
			Events: []*model.Event{
				{SandboxID: sb.ID, Type: model.EventStatus, Data: string(model.StatusStopping), At: now},
				{SandboxID: sb.ID, RunID: r.ID, Type: model.EventRunCancel},
			},
			Sandbox: &store.SandboxFence{ID: sb.ID, Status: model.StatusRunning, Revision: sb.Revision}, MoveTo: model.StatusStopping}
		var then func(*model.Run, []*model.Run) *model.Run
		if resume {
			resumeID = resumedID(r.ID)
			requested := o.lastModel(ctx, r)
			then = func(r *model.Run, before []*model.Run) *model.Run {
				at := now // after the stop, and after what comes before it
				for _, b := range before {
					if b.CreatedAt.After(at) {
						at = b.CreatedAt
					}
				}
				return &model.Run{ID: resumeID, SandboxID: r.SandboxID, Tenant: r.Tenant, Slug: r.Slug, Task: r.Task, Status: model.RunQueued,
					CreatedAt: at.Add(time.Microsecond), ResumeOf: r.ID, Session: r.Session, Mode: model.RunResume, ChatID: r.ChatID,
					RequestedModel: requested, Settings: r.Settings.Clone()}
			}
		}
		if _, err := o.settleThen(ctx, r, settle, true, then); err != nil {
			return err
		}
		done = true
		sb.Status, sb.Error = model.StatusStopping, ""
		sb.Revision++
		return nil
	})
	if !done {
		return nil, "", err
	}
	if err != nil {
		// Committed: it does not go through the lock's transaction.
		o.Log.Error("claim lock released with an error after an interruption", "component", "orchestrator", "kind", "lock_release", "sandbox_id", sb.ID, "err", err)
	}
	o.Log.Info("sandbox status", "id", sb.ID, "slug", sb.Slug, "status", sb.Status, "pod", sb.PodName, "ip", sb.IP, "agent", sb.AgentVersion)
	return sb, resumeID, nil
}

// cancelResumed cancels the run that continues r, which a rollout interrupted: a person who stops r
// may not have seen yet that it goes on under another id.
func (o *Orchestrator) cancelResumed(ctx context.Context, r *model.Run) error {
	next, err := o.Store.GetRun(ctx, resumedID(r.ID))
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = o.CancelRun(ctx, next.SandboxID, next.ID)
	return err
}
