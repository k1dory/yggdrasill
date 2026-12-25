package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// File transfer limits and the blob namespace used for them.
const (
	fsBlobPrefix = "fs/"
	fsBlobTTL    = time.Hour
)

// FSBlobName is the blob a file transfer of sandbox id travels in; the agent API confines a
// pod to its own sandbox's names.
func FSBlobName(sandboxID string) string { return fsBlobPrefix + sandboxID + "/" + newID("blob") }

// OwnsFSBlob reports whether name is a transfer blob of sandbox id.
func OwnsFSBlob(sandboxID, name string) bool {
	return strings.HasPrefix(name, fsBlobPrefix+sandboxID+"/")
}

// CleanFSPath normalises a workspace path: relative to /workspace, no escape above it.
func CleanFSPath(p string) (string, error) {
	p = strings.TrimSpace(p)
	p = strings.TrimPrefix(p, "/workspace")
	p = strings.TrimPrefix(p, "/")
	if p == "" {
		return ".", nil
	}
	c := path.Clean("/" + p)
	if c == "/" {
		return ".", nil
	}
	return strings.TrimPrefix(c, "/"), nil
}

// FS asks the sandbox's pod to perform one file operation and waits for its answer. A
// sleeping sandbox is woken first when wake is set (otherwise ErrConflict). The pod answers
// through an fs.result event, so the request works whichever replica the pod talks to.
func (o *Orchestrator) FS(ctx context.Context, sandboxID string, req model.FSRequest, wake bool, timeout time.Duration) (res *model.FSResult, err error) {
	if o.Hub == nil {
		return nil, errors.New("file operations need the event hub")
	}
	p, err := CleanFSPath(req.Path)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	asked := req
	req.Path = p
	written := "" // the path that holds another file afterwards
	switch req.Op {
	case model.FSList, model.FSRead, model.FSPorts:
	case model.FSWrite, model.FSPut:
		written = req.Path
	case model.FSGit:
		if req.Git == nil || hasDotDot(asked.Path) {
			return nil, fmt.Errorf("%w: a git operation and a path without ..", ErrBadRequest)
		}
	case model.FSDelete, model.FSMove:
		// Cleaning "a/../../b" would delete another path than the one that was meant.
		if hasDotDot(asked.Path) || hasDotDot(asked.To) {
			return nil, fmt.Errorf("%w: .. in the path", ErrBadRequest)
		}
		if req.Op == model.FSMove {
			if req.To, err = CleanFSPath(req.To); err != nil {
				return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
			}
			written = req.To
		}
	default:
		return nil, fmt.Errorf("%w: unknown file operation %q", ErrBadRequest, req.Op)
	}
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	switch sb.Status {
	case model.StatusDeleting, model.StatusStopping:
		return nil, fmt.Errorf("%w: sandbox is %s", ErrConflict, sb.Status)
	case model.StatusSleeping, model.StatusError:
		if !wake {
			return nil, fmt.Errorf("%w: sandbox is %s (wake it first)", ErrConflict, sb.Status)
		}
		if _, err := o.Wake(ctx, sandboxID); err != nil {
			return nil, err
		}
	}
	if timeout <= 0 {
		timeout = time.Minute
	}
	req.Until, req.Versions, req.MaxBytes = time.Now().Add(timeout), true, o.Cfg.Files.MaxFile
	deadline := time.After(timeout)
	if req.Op == model.FSDelete || req.Op == model.FSMove || req.Op == model.FSGit && req.Git.Do == model.GitDoPull {
		if req.Instance, err = o.awaitInstance(ctx, sandboxID, deadline); err != nil {
			return nil, err
		}
	}
	if written != "" {
		undo, err := o.keepWritten(ctx, sandboxID, written)
		if err != nil {
			return nil, err
		}
		defer func() {
			if res == nil || !res.OK {
				undo()
			}
		}()
	}
	req.ID = newID("fs")
	// Only answers: a run streaming output meanwhile must not crowd the answer out of the buffer.
	ch, cancel := o.Hub.SubscribeTypes(sandboxID, model.EventFSResult)
	defer cancel()
	b, _ := json.Marshal(req)
	if err := o.emit(ctx, model.Event{SandboxID: sandboxID, Type: model.EventFSRequest, Data: string(b)}); err != nil {
		return nil, err
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline:
			if req.Instance != 0 {
				return nil, fmt.Errorf("%w: no answer to %s %s: it may have been done or not, look before you repeat it", ErrTimeout, req.Op, req.Path)
			}
			return nil, fmt.Errorf("%w: no answer to %s %s", ErrTimeout, req.Op, req.Path)
		case e := <-ch:
			if e.Type != model.EventFSResult {
				continue
			}
			var res model.FSResult
			if json.Unmarshal([]byte(e.Data), &res) != nil || res.Request != req.ID {
				continue
			}
			if !res.OK && strings.HasPrefix(res.Error, model.FSUnknownOp) {
				return nil, ErrFilesOutdated
			}
			return &res, nil
		}
	}
}

// ErrFilesOutdated: the sandbox's runner is of a release that cannot do the file operation.
var ErrFilesOutdated = fmt.Errorf("%w: the sandbox's runner is of an older release and cannot do this; put the sandbox to sleep and wake it on a current agent image", ErrConflict)

func hasDotDot(p string) bool { return slices.Contains(strings.Split(p, "/"), "..") }

// awaitInstance waits until the sandbox runs and says which instance does.
func (o *Orchestrator) awaitInstance(ctx context.Context, sandboxID string, deadline <-chan time.Time) (int, error) {
	for {
		sb, err := o.Store.GetSandbox(ctx, sandboxID)
		if err != nil {
			return 0, err
		}
		if sb.Status == model.StatusRunning {
			return sb.Instance, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-deadline:
			return 0, fmt.Errorf("%w: the sandbox is %s, nothing was done", ErrTimeout, sb.Status)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// PendingFS lists the file requests of a sandbox after event id after that have no answer
// yet (runner side). Pages of requests are walked until an unanswered one is found or the
// stream ends, so a long history of answered requests never hides a new one. Requests older
// than ten minutes, or than the caller waits, are not worth answering.
func (o *Orchestrator) PendingFS(ctx context.Context, sandboxID string, after int64) ([]*model.Event, error) {
	return o.PendingFSOf(ctx, sandboxID, 0, after)
}

// PendingFSOf is PendingFS for the runner of an instance: requests for another one are left out.
func (o *Orchestrator) PendingFSOf(ctx context.Context, sandboxID string, instance int, after int64) ([]*model.Event, error) {
	const page = 100
	since := time.Now().Add(-10 * time.Minute)
	var out []*model.Event
	var answered map[string]bool
	for {
		reqs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sandboxID, AfterID: after, Types: []string{model.EventFSRequest}, From: since, Limit: page})
		if err != nil {
			return nil, err
		}
		if len(reqs) == 0 {
			return out, nil
		}
		if answered == nil {
			if answered, err = o.answeredFS(ctx, sandboxID, reqs[0].ID, since); err != nil {
				return nil, err
			}
		}
		for _, e := range reqs {
			var req model.FSRequest
			if json.Unmarshal([]byte(e.Data), &req) == nil && !answered[req.ID] &&
				(req.Instance == 0 || instance == 0 || req.Instance == instance) && (req.Until.IsZero() || time.Now().Before(req.Until)) {
				out = append(out, e)
			}
		}
		if len(reqs) < page {
			return out, nil
		}
		after = reqs[len(reqs)-1].ID
	}
}

// answeredFS collects the ids of requests answered after event id from.
func (o *Orchestrator) answeredFS(ctx context.Context, sandboxID string, from int64, since time.Time) (map[string]bool, error) {
	const page = 500
	answered := map[string]bool{}
	for {
		done, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sandboxID, AfterID: from, Types: []string{model.EventFSResult}, From: since, Limit: page})
		if err != nil {
			return nil, err
		}
		for _, e := range done {
			var res model.FSResult
			if json.Unmarshal([]byte(e.Data), &res) == nil {
				answered[res.Request] = true
			}
		}
		if len(done) < page {
			return answered, nil
		}
		from = done[len(done)-1].ID
	}
}

// AnswerFS records the pod's answer to a file request.
func (o *Orchestrator) AnswerFS(ctx context.Context, sandboxID string, res model.FSResult) error {
	if res.Request == "" {
		return fmt.Errorf("%w: request id is required", ErrBadRequest)
	}
	b, _ := json.Marshal(res)
	return o.emit(ctx, model.Event{SandboxID: sandboxID, Type: model.EventFSResult, Data: string(b)})
}

// purgeFSBlobs drops transfer blobs nobody collected (the reconciler calls it on the leader).
func (o *Orchestrator) purgeFSBlobs(ctx context.Context) {
	if n, err := o.Store.DeleteBlobsBefore(ctx, fsBlobPrefix, time.Now().Add(-fsBlobTTL)); err != nil {
		o.Log.Error("purge file blobs", "component", "store", "kind", "purge_blobs", "err", err)
	} else if n > 0 {
		o.Log.Info("purged uncollected file blobs", "count", n)
	}
}
