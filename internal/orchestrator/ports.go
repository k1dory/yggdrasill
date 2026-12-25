package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// ErrNotRunning: the sandbox has no pod to ask, and the request does not wake it.
var ErrNotRunning = fmt.Errorf("%w: the sandbox does not run, wake it first", ErrConflict)

// ErrServicePrivate: a preview would show a service that is declared private.
var ErrServicePrivate = store.ErrServicePrivate

// portsWait is how long the runner has to say what listens.
const portsWait = 15 * time.Second

// Ports are the TCP ports that listen in the running sandbox, by number, without the sandbox's own.
func (o *Orchestrator) Ports(ctx context.Context, sb *model.Sandbox) ([]model.Port, error) {
	if sb.Status != model.StatusRunning {
		return nil, fmt.Errorf("%w: it is %s", ErrNotRunning, sb.Status)
	}
	res, err := o.FS(ctx, sb.ID, model.FSRequest{Op: model.FSPorts, Path: "."}, false, portsWait)
	if err != nil {
		return nil, err
	}
	if !res.OK {
		return nil, fmt.Errorf("%w: %s", ErrRuntime, res.Error)
	}
	services, err := o.Store.ListServices(ctx, sb.ID)
	if err != nil {
		return nil, err
	}
	out := []model.Port{}
	for _, p := range res.Ports {
		if p.Port == runnerPort {
			continue
		}
		p.Service = ""
		for _, s := range services {
			if s.Port == p.Port {
				p.Service = s.Name
			}
		}
		out = append(out, p)
	}
	return out, nil
}

// mayPreview refuses a preview of a private service's port.
func (o *Orchestrator) mayPreview(ctx context.Context, sandboxID string, port int) error {
	if port == 0 {
		return nil
	}
	all, err := o.Store.ListServices(ctx, sandboxID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	for _, s := range all {
		if s.Private && s.Port == port {
			return fmt.Errorf("%w: %d is of %s", ErrServicePrivate, port, s.Name)
		}
	}
	return nil
}
