package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// ModelChoice is what a message or a run of a sandbox may ask for.
type ModelChoice struct {
	// Default is the model used when none is asked for; "": the harness's own.
	Default string `json:"default"`
	// Models are the ones that may be asked for, Default first.
	Models []string `json:"models"`
}

// Profiles says which models may be asked for in a sandbox besides its own now
// (catalog.Service.AllowedModels).
type Profiles interface {
	AllowedModels(ctx context.Context, sb *model.Sandbox) ([]string, error)
}

// Models are the models that may be asked for in the sandbox now: what every message and run is
// checked against.
func (o *Orchestrator) Models(ctx context.Context, sb *model.Sandbox) (ModelChoice, error) {
	c := ModelChoice{Models: []string{}}
	l := sb.Launch
	if l == nil || l.Model == "" {
		return c, nil
	}
	allowed := l.AllowedModels
	if o.Profiles != nil {
		var err error
		if allowed, err = o.Profiles.AllowedModels(ctx, sb); err != nil {
			return c, err
		}
	}
	c.Default, c.Models = l.Model, append(c.Models, l.Model)
	for _, m := range allowed {
		if m != l.Model {
			c.Models = append(c.Models, m)
		}
	}
	return c, nil
}

// requestedModel is name as runs and messages keep it: "" for the profile's own model.
func (o *Orchestrator) requestedModel(ctx context.Context, sb *model.Sandbox, name string) (string, error) {
	if name == "" || sb.Launch != nil && name == sb.Launch.Model {
		return "", nil
	}
	c, err := o.Models(ctx, sb)
	if err != nil {
		return "", err
	}
	if slices.Contains(c.Models, name) {
		return name, nil
	}
	if len(c.Models) == 0 {
		return "", fmt.Errorf("%w: model %q: the sandbox's profile offers no choice of model (spec.model.allowed)", ErrBadRequest, name)
	}
	return "", fmt.Errorf("%w: model %q is not one the sandbox's profile allows: %s", ErrBadRequest, name, strings.Join(c.Models, ", "))
}

// CheckModel says whether a message to the sandbox may ask for the model.
func (o *Orchestrator) CheckModel(ctx context.Context, sb *model.Sandbox, name string) error {
	_, err := o.requestedModel(ctx, sb, name)
	return err
}

// takes says whether run r, queued or running, can carry a message for the model with the settings: a
// run has one set of settings. As for the model, an ACP
// conversation changes it between two turns, when its runner says it can; any other harness has one
// model for the run's whole life.
func (o *Orchestrator) takes(sb *model.Sandbox, r *model.Run, requested string, settings *model.TurnSettings) bool {
	if !r.Settings.Same(settings) {
		return false
	}
	if r.Status == model.RunRunning && r.SwitchesModel && o.harnessInput(sb) == harness.InputACP {
		return true
	}
	return r.RequestedModel == requested
}

// cannotRunOn says why the queued run q cannot start on the model it asks for ("": it can): the
// profile no longer allows it, or the pod's runner is of a release that cannot change it.
func (o *Orchestrator) cannotRunOn(ctx context.Context, q *model.Run, switches bool) (why string, err error) {
	if q.RequestedModel == "" {
		return "", nil
	}
	sb, err := o.Store.GetSandbox(ctx, q.SandboxID)
	if err != nil {
		return "", err
	}
	c, err := o.Models(ctx, sb)
	switch {
	case err != nil:
		return "", err
	case !slices.Contains(c.Models, q.RequestedModel):
		return "the sandbox's profile no longer allows it; it allows: " + strings.Join(c.Models, ", "), nil
	case !switches:
		return "the sandbox's runner is of a release that cannot change the model: restart the sandbox on the current one", nil
	}
	return "", nil
}

// refuseModel ends the queued run q, which cannot start on the model it asks for: the conversation
// says why instead of an answer by another model.
func (o *Orchestrator) refuseModel(ctx context.Context, q *model.Run, why string) error {
	return o.refuseRun(ctx, q, func(r *model.Run, ids []int64) harness.ACPLine { return harness.ModelLine(r.RequestedModel, why, ids) })
}

// refuseRun ends the queued run q as failed; line tells the conversation why, given the events of
// the messages it carries.
func (o *Orchestrator) refuseRun(ctx context.Context, q *model.Run, line func(r *model.Run, ids []int64) harness.ACPLine) error {
	queued, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: q.SandboxID, RunID: q.ID, Types: []string{model.EventRunQueued}, Limit: 1})
	if err != nil {
		return err
	}
	var evs []*model.Event
	var lost store.MessageOutcome
	_, err = o.Store.SettleRunWithEvents(ctx, store.Settle{RunID: q.ID, From: []model.RunStatus{model.RunQueued}, To: model.RunFailed, ExitCode: 1, FinishedAt: time.Now(),
		Messages: &lost,
		Leave: func(r *model.Run, input []*model.Event) ([]*model.Run, []*model.Event) {
			var ids []int64
			for _, e := range append(queued, input...) {
				ids = append(ids, e.ID)
			}
			lost.Failed = ids
			evs = []*model.Event{{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunOutput, Data: line(r, ids).String()},
				{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunDone, Data: string(model.RunFailed)}}
			return nil, evs
		}})
	if errors.Is(err, store.ErrConflict) {
		return nil // cancelled or claimed meanwhile
	}
	if err == nil {
		o.publish(evs)
	}
	return err
}

// lastModel is the model of the last message r's agent took: what an interrupted run goes on with.
func (o *Orchestrator) lastModel(ctx context.Context, r *model.Run) string {
	if now, err := o.Store.GetRun(ctx, r.ID); err == nil {
		r = now
	}
	if r.InputTaken != nil && *r.InputTaken > 0 {
		evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: r.SandboxID, RunID: r.ID, Types: []string{model.EventInput}, AfterID: *r.InputTaken - 1, Limit: 1})
		if err == nil && len(evs) == 1 {
			return evs[0].Model
		}
	}
	return r.RequestedModel
}
