package orchestrator

import (
	"context"
	"errors"
	"slices"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// Runs that wait in a sandbox without a pod. Nobody claims them until something starts a pod, and
// the request that queued one starts it only when it found the sandbox asleep: a message accepted
// while the sandbox still read running (its pod already lost, or being stopped) would wait for ever.
// The reconciler goes after them: it starts the sandbox for work that had no start of its own yet,
// and in a sandbox in error fails the rest with the reason.
//
// What keeps a pod that dies every time from being started in a circle: a start (the status waking)
// is owed only to a message that came after the last one, or when a run got going since. So each
// automatic start needs either new work or a queued run used up. A start that did not get as far as a
// pod is tried once more.

// maxServing bounds the sandboxes started at once for the runs that wait in them: a lost node takes
// many pods with it, and a start waits for the old pod to go.
const maxServing = 4

// serveQueued looks after the queued runs of a sandbox without a pod, beside the pass: a start may
// wait for the cluster. One at a time per sandbox.
func (o *Orchestrator) serveQueued(ctx context.Context, id string) {
	if _, err := o.Store.QueuedRun(ctx, id); err != nil {
		return // none, or the next pass looks again
	}
	o.mu.Lock()
	busy := o.serving[id]
	if !busy {
		o.serving[id] = true
	}
	o.mu.Unlock()
	if busy {
		return
	}
	go func() {
		defer func() { o.mu.Lock(); delete(o.serving, id); o.mu.Unlock() }()
		o.servingSlots <- struct{}{}
		defer func() { <-o.servingSlots }()
		ctx, cancel := o.detached(ctx)
		defer cancel()
		if err := o.startOrFailQueued(ctx, id); err != nil {
			o.Log.Error("serve queued runs", "component", "orchestrator", "kind", "wake", "sandbox_id", id, "err", err) // the next pass goes on
		}
	}()
}

func (o *Orchestrator) startOrFailQueued(ctx context.Context, id string) error {
	sb, err := o.Store.GetSandbox(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !isAsleep(sb) {
		return nil
	}
	runs, err := o.Store.QueryRuns(ctx, store.Filter{SandboxID: id, Status: string(model.RunQueued)})
	if err != nil || len(runs) == 0 {
		return err
	}
	owed, err := o.owedStart(ctx, sb, runs)
	if err != nil {
		return err
	}
	reason := sb.Error
	if owed {
		_, err := o.Wake(ctx, id)
		if !errors.Is(err, ErrForbidden) {
			// Started; or refused for now (the quota), which is tried again until the start is no
			// longer owed; or failed, and the sandbox in error now says why.
			if errors.Is(err, ErrQuota) || errors.Is(err, ErrConflict) {
				return nil
			}
			return err
		}
		reason = err.Error()
	} else if qerr := o.checkQuota(ctx, sb.Tenant, sb.Slug, false); errors.Is(qerr, ErrQuota) {
		reason += "; " + qerr.Error()
	}
	if sb.Status != model.StatusError {
		return nil // put to sleep: they wait for the next wake
	}
	return o.failQueued(ctx, sb, reason)
}

// owedStart says whether the sandbox is to be started for its queued runs. Not when it has been
// without a pod for longer than a start may take: what is left from long ago (the control plane was
// away, the quota stayed full) is not executed out of the blue.
func (o *Orchestrator) owedStart(ctx context.Context, sb *model.Sandbox, runs []*model.Run) (bool, error) {
	var last, before, waking, stopping model.Event // the latest status, the latest two starts, the latest stop
	ran := false                                   // the latest start brought the pod up
	for {
		evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sb.ID, Types: []string{model.EventStatus}, AfterID: last.ID, Limit: 500})
		if err != nil {
			return false, err
		}
		for _, e := range evs {
			switch last = *e; model.SandboxStatus(e.Data) {
			case model.StatusWaking:
				before, waking, ran = waking, *e, false
			case model.StatusRunning:
				ran = true
			case model.StatusStopping:
				stopping = *e
			}
		}
		if len(evs) < 500 {
			break
		}
	}
	if last.Data == string(sb.Status) && time.Since(last.At) > o.Cfg.ReadyTimeout {
		return false, nil
	}
	if stopping.ID > waking.ID {
		// Somebody stopped it: only what was said after that starts it again.
		return slices.ContainsFunc(runs, func(r *model.Run) bool { return r.CreatedAt.After(stopping.At) }), nil
	}
	if !ran && sb.PodName == "" {
		waking = before // it did not get to a pod (the replica died, the cluster refused): once more
	}
	if slices.ContainsFunc(runs, func(r *model.Run) bool { return r.CreatedAt.After(waking.At) }) {
		return true, nil // its event may still be on its way
	}
	since, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sb.ID, AfterID: waking.ID, Limit: 1,
		Types: []string{model.EventRunQueued, model.EventInput, model.EventRunStart}})
	return len(since) > 0, err
}

// failQueued fails the runs that wait in the sandbox in error sb, as it was read: ErrFenced once it
// is started, by whoever does. A claim and this take a run only while it is queued, so it is never
// both executed and failed. Under conversationLock: a message joins the run before, and is named in
// its failure, or finds it finished.
func (o *Orchestrator) failQueued(ctx context.Context, sb *model.Sandbox, reason string) error {
	fence := store.SandboxFence{ID: sb.ID, Status: sb.Status, Revision: sb.Revision}
	err := o.Store.WithTenantLock(ctx, conversationLock(sb.ID), func(ctx context.Context) error {
		runs, err := o.Store.QueryRuns(ctx, store.Filter{SandboxID: sb.ID, Status: string(model.RunQueued)})
		if err != nil {
			return err
		}
		for _, r := range runs {
			evs := []*model.Event{{SandboxID: sb.ID, RunID: r.ID, Type: model.EventRunOutput, Data: "[control plane] run not started: " + reason}}
			_, err := o.settleLeaving(ctx, r, store.Settle{RunID: r.ID, From: []model.RunStatus{model.RunQueued},
				To: model.RunFailed, ExitCode: -1, FinishedAt: time.Now(), Events: evs, Sandbox: &fence}, false)
			if errors.Is(err, store.ErrFenced) {
				return err
			}
			if err != nil && !errors.Is(err, store.ErrConflict) { // cancelled meanwhile
				return err
			}
		}
		return nil
	})
	if errors.Is(err, store.ErrFenced) {
		return nil
	}
	return err
}

// neverStarted is what a run that failed before it started leaves behind: input and its own message,
// in the events unstarted.
func neverStarted(r *model.Run, input []*model.Event, unstarted []int64) (l left) {
	for _, e := range input {
		l.messages.Failed = append(l.messages.Failed, e.ID)
	}
	l.say(r, harness.Unprocessed, "The run failed before it started: the agent did not receive these messages.", append(unstarted, l.messages.Failed...))
	return l
}

// queuedWhileIdle: work came while the pass was deciding that the sandbox is idle. Work that waited
// for the whole idle time is not that: the pod does not take it.
func (o *Orchestrator) queuedWhileIdle(ctx context.Context, sb *model.Sandbox) bool {
	runs, err := o.Store.QueryRuns(ctx, store.Filter{SandboxID: sb.ID, Status: string(model.RunQueued)})
	return err != nil || slices.ContainsFunc(runs, func(r *model.Run) bool { return time.Since(r.CreatedAt) < sb.IdleDuration() })
}
