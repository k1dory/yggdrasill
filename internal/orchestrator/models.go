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

// Models are the models the sandbox's profile allows (spec.model), as they were when the sandbox
// was created.
func Models(sb *model.Sandbox) ModelChoice {
	c := ModelChoice{Models: []string{}}
	if l := sb.Launch; l != nil && l.Model != "" {
		c.Default, c.Models = l.Model, append(c.Models, l.Model)
		for _, m := range l.AllowedModels {
			if m != l.Model {
				c.Models = append(c.Models, m)
			}
		}
	}
	return c
}

// requestedModel is name as runs and messages keep it: "" for the profile's own model.
func requestedModel(sb *model.Sandbox, name string) (string, error) {
	c := Models(sb)
	if name == "" || name == c.Default {
		return "", nil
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
func CheckModel(sb *model.Sandbox, name string) error {
	_, err := requestedModel(sb, name)
	return err
}

// takes says whether run r, queued or running, can carry a message for the model: an ACP
// conversation changes it between two turns, when its runner says it can; any other harness has one
// model for the run's whole life.
func (o *Orchestrator) takes(sb *model.Sandbox, r *model.Run, requested string) bool {
	if r.Status == model.RunRunning && r.SwitchesModel && o.harnessInput(sb) == harness.InputACP {
		return true
	}
	return r.RequestedModel == requested
}

// refuseModel ends the queued run q, which asks for a model the pod's runner cannot put the agent on
// (it is of an older release): the conversation says so instead of an answer by another model.
func (o *Orchestrator) refuseModel(ctx context.Context, q *model.Run) error {
	queued, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: q.SandboxID, RunID: q.ID, Types: []string{model.EventRunQueued}, Limit: 1})
	if err != nil {
		return err
	}
	var evs []*model.Event
	_, err = o.Store.SettleRunWithEvents(ctx, store.Settle{RunID: q.ID, From: []model.RunStatus{model.RunQueued}, To: model.RunFailed, ExitCode: 1, FinishedAt: time.Now(),
		Leave: func(r *model.Run, input []*model.Event) ([]*model.Run, []*model.Event) {
			var ids []int64
			for _, e := range append(queued, input...) {
				ids = append(ids, e.ID)
			}
			line := harness.ModelLine(r.RequestedModel, "the sandbox's runner is of a release that cannot change the model: restart the sandbox on the current one", ids)
			evs = []*model.Event{{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunOutput, Data: line.String()},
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
