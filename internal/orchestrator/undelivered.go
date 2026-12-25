package orchestrator

import (
	"context"
	"errors"
	"slices"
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

// alsoUndeliveredID names the run after such a run, when the messages asked for different models.
func alsoUndeliveredID(runID string) string { return KeyedID("also-undelivered|"+runID, "run") }

// left is what a run leaves behind when it ends: the messages it accepted and its agent did not, or
// may not have, taken.
type left struct {
	next  []*model.Run   // carry what the agent never got; empty: nothing, or it is not to be carried
	lines []*model.Event // what the conversation says of the rest

	messages store.MessageOutcome // the rest, by event
}

func (l *left) say(r *model.Run, outcome, text string, ids []int64) {
	l.lines = append(l.lines, &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunOutput, Data: harness.Undelivered(outcome, text, ids).String()})
}

// leftBy is what r leaves behind when its pod goes away or a person cancels it. input is its input
// past what the runner confirmed: messages never handed to the runner were certainly not taken, the
// others may or may not have been. The first go to the next run (carry), the others are never sent
// again: the conversation names them, and the person decides. unstarted is, for a run cancelled
// before it started, the event that carries its own message.
func leftBy(r *model.Run, input []*model.Event, carry bool, unstarted []int64) (l left) {
	var never []*model.Event
	var unsure []int64
	for _, e := range input {
		if r.InputOffered != nil && e.ID > *r.InputOffered {
			never = append(never, e)
		} else {
			unsure = append(unsure, e.ID)
		}
	}
	l.messages.Failed = unsure
	if len(unsure) > 0 {
		text := "The run ended before the agent confirmed these messages: it may not have received them. They are not sent again."
		if r.InputTaken == nil {
			text, unsure = "The run ended and its runner does not say which messages the agent received: the last ones may not have arrived. They are not sent again.", nil
		}
		l.say(r, harness.Unconfirmed, text, unsure)
	}
	if carry {
		l.next = carrying(r, never)
		return l
	}
	for _, e := range never {
		l.messages.Cancelled = append(l.messages.Cancelled, e.ID)
		unstarted = append(unstarted, e.ID)
	}
	if len(unstarted) > 0 {
		l.say(r, harness.Unprocessed, "The run was cancelled before the agent received these messages: they were not processed.", unstarted)
	}
	return l
}

// settleLeaving settles r together with what it leaves behind. s.Events come first, then what the
// conversation says of the messages, run.finished, and the next run's run.queued.
func (o *Orchestrator) settleLeaving(ctx context.Context, r *model.Run, s store.Settle, carry bool) (*model.Run, error) {
	return o.settleThen(ctx, r, s, carry, nil)
}

// settleThen is settleLeaving that queues one more run behind those: then of the settled run and them.
func (o *Orchestrator) settleThen(ctx context.Context, r *model.Run, s store.Settle, carry bool, then func(r *model.Run, before []*model.Run) *model.Run) (*model.Run, error) {
	sb, err := o.Store.GetSandbox(ctx, r.SandboxID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, err
	}
	gone := err != nil || sb.Status == model.StatusDeleting // the conversation goes with the sandbox
	var unstarted []int64
	if !carry && r.Status == model.RunQueued {
		queued, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: r.SandboxID, RunID: r.ID, Types: []string{model.EventRunQueued}, Limit: 1})
		if err != nil {
			return nil, err
		}
		for _, e := range queued {
			unstarted = append(unstarted, e.ID)
		}
	}
	var evs []*model.Event
	s.Messages = &store.MessageOutcome{}
	s.Leave = func(r *model.Run, input []*model.Event) ([]*model.Run, []*model.Event) {
		var l left
		switch {
		case gone:
		case !carry && s.To == model.RunFailed:
			l = neverStarted(r, input, unstarted)
		default:
			l = leftBy(r, input, carry, unstarted)
		}
		*s.Messages = l.messages
		if then != nil && !gone {
			l.next = append(l.next, then(r, l.next))
		}
		evs = append(l.lines, &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunDone, Data: string(s.To)})
		for _, next := range l.next {
			evs = append(evs, queuedEvent(next))
		}
		return l.next, evs
	}
	settled, err := o.Store.SettleRunWithEvents(ctx, s)
	if err == nil {
		o.publish(append(slices.Clone(s.Events), evs...))
	}
	return settled, err
}

func queuedEvent(r *model.Run) *model.Event {
	return &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventRunQueued, Data: r.ResumeOf}
}

// undelivered is what runID leaves behind when its runner finished it, having taken the input up to
// lastInput: the run to queue for the messages past it (nil: none, or the run is settled, or its
// sandbox is going away). failed: the harness crashed, and what was written to it since it last
// confirmed a message may be lost with it.
func (o *Orchestrator) undelivered(ctx context.Context, sandboxID, runID string, lastInput int64, failed bool) (l left, err error) {
	r, err := o.Store.GetRun(ctx, runID)
	if err != nil {
		return l, err
	}
	if r.SandboxID != sandboxID {
		return l, store.ErrNotFound
	}
	if r.Status != model.RunQueued && r.Status != model.RunRunning {
		return l, nil
	}
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if errors.Is(err, store.ErrNotFound) || err == nil && sb.Status == model.StatusDeleting {
		return l, nil
	}
	if err != nil {
		return l, err
	}
	from := lastInput
	if failed && r.InputTaken != nil {
		from = min(from, *r.InputTaken)
	}
	evs, err := o.inputsAfter(ctx, r, from)
	if err != nil {
		return l, err
	}
	if evs, err = o.withoutCancelled(ctx, r, evs, lastInput, &l); err != nil {
		return l, err
	}
	var unsure []int64
	for len(evs) > 0 && evs[0].ID <= lastInput {
		unsure, evs = append(unsure, evs[0].ID), evs[1:]
	}
	l.messages.Failed = unsure
	if len(unsure) > 0 {
		l.say(r, harness.Unconfirmed, "The agent's process ended before it confirmed these messages: it may not have received them. They are not sent again.", unsure)
	}
	l.next = carrying(r, evs)
	return l, nil
}

// inputsAfter is every input event of the run past id after, in order.
func (o *Orchestrator) inputsAfter(ctx context.Context, r *model.Run, after int64) (out []*model.Event, err error) {
	for {
		evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: r.SandboxID, RunID: r.ID, Types: []string{model.EventInput}, AfterID: after, Limit: 500})
		if err != nil {
			return nil, err
		}
		out = append(out, evs...)
		if len(evs) < 500 {
			return out, nil
		}
		after = evs[len(evs)-1].ID
	}
}

// carrying are the runs to queue after r for the messages evs: one for each stretch of messages that
// asked for the same model.
func carrying(r *model.Run, evs []*model.Event) (out []*model.Run) {
	id := undeliveredID(r.ID)
	for len(evs) > 0 {
		n := 1
		for n < len(evs) && evs[n].Model == evs[0].Model {
			n++
		}
		r = carryingOne(r, id, evs[:n])
		out, evs, id = append(out, r), evs[n:], alsoUndeliveredID(r.ID)
	}
	return out
}

// carryingOne is the run id that carries evs after r. It is dated by the first of them: it runs
// before what was queued after that message.
func carryingOne(r *model.Run, id string, evs []*model.Event) *model.Run {
	texts, ids := make([]string, len(evs)), make([]int64, len(evs))
	for i, e := range evs {
		texts[i], ids[i] = e.Data, e.ID
	}
	at := evs[0].At
	if !at.After(r.CreatedAt) {
		at = r.CreatedAt.Add(time.Millisecond) // the clocks of two replicas: the next run is the later one
	}
	return &model.Run{ID: id, SandboxID: r.SandboxID, Tenant: r.Tenant, Slug: r.Slug, Task: joinMessages(texts),
		Status: model.RunQueued, CreatedAt: at, ResumeOf: r.ID, Session: r.Session, Mode: model.RunMessage, ChatID: r.ChatID, RequestedModel: evs[0].Model, Settings: r.Settings.Clone(), Carries: ids}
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
