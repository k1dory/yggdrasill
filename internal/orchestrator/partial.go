package orchestrator

import (
	"context"
	"fmt"
	"strings"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// PutPartial records what the run's agent is writing and wakes the streams that show it.
func (o *Orchestrator) PutPartial(ctx context.Context, run *model.Run, d harness.Draft) error {
	if o.Cfg.NoPartialText {
		// What a control plane without the call answers: the runner sends no more for this run.
		return fmt.Errorf("%w: partial text is turned off (sandbox.partial_text)", store.ErrNotFound)
	}
	if run.Status != model.RunRunning {
		return fmt.Errorf("%w: run is %s", ErrConflict, run.Status)
	}
	// PostgreSQL takes no NUL in a text; one character for another keeps the offsets.
	clean := func(s string) string { return strings.ReplaceAll(s, "\x00", "\uFFFD") }
	p := &store.RunPartial{SandboxID: run.SandboxID, RunID: run.ID, MessageKey: clean(d.MessageKey), Kind: d.Kind, Text: clean(d.Text)}
	if err := o.Store.PutRunPartial(ctx, p, d.Offset); err != nil {
		return err
	}
	o.publish([]*model.Event{{SandboxID: run.SandboxID, RunID: run.ID, Type: model.EventRunPartial}})
	return nil
}
