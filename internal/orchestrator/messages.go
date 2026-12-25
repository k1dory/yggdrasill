package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

var (
	ErrMessageTaken   = errors.New("the agent has got the message")
	ErrMessageFailed  = errors.New("the message's run ended, and whether the agent got the message is not known: do not send it again automatically")
	ErrQueueFull      = errors.New("too many messages wait")
	ErrRecallOutdated = errors.New("the sandbox's runner has the message and is of a release that cannot give it back: restart the sandbox on the current release")
)

// recallWait is how long a cancel waits for the runner's word.
const recallWait = 10 * time.Second

// CheckClient says whether c may be a message's label. Its text is not in the error.
func CheckClient(c map[string]string) error {
	for k, v := range c {
		if !utf8.ValidString(k+v) || strings.ContainsRune(k+v, 0) {
			return fmt.Errorf("%w: client: not a text", ErrBadRequest)
		}
	}
	if b, err := json.Marshal(c); err != nil || len(b) > model.MaxClientLabel {
		return fmt.Errorf("%w: client: at most %d bytes of JSON", ErrBadRequest, model.MaxClientLabel)
	}
	return nil
}

// inTask is msg as the task of a run brings it.
func inTask(msg *model.SentMessage, text string) *model.SentMessage {
	msg.Text = text
	return msg
}

// Message is what became of a message.
func (o *Orchestrator) Message(ctx context.Context, sandboxID, id string) (*model.SentMessage, error) {
	s, err := o.Store.GetMessage(ctx, sandboxID, id)
	if err != nil {
		return nil, err
	}
	s.State = shownState(s.State)
	if s.State == model.MessageWaiting {
		// A replica of an older release settles a run and leaves its messages.
		r, err := o.Store.GetRun(ctx, s.RunID)
		if err != nil {
			return nil, err
		}
		if r.Status != model.RunQueued && r.Status != model.RunRunning {
			if s, err = o.Store.GetMessage(ctx, sandboxID, id); err != nil { // moved on between the two reads?
				return nil, err
			}
			if s.State = shownState(s.State); s.State == model.MessageWaiting && s.RunID == r.ID {
				s.State = model.MessageFailed
			}
		}
	}
	return s, nil
}

func shownState(state string) string {
	if state == model.MessageRecalled {
		return model.MessageWaiting
	}
	return state
}

// nameMessages gives the user turns what is known of them as messages.
func (o *Orchestrator) nameMessages(ctx context.Context, sandboxID string, msgs []model.Message) error {
	var turns []int64
	for _, m := range msgs {
		if m.Role == model.RoleUser {
			turns = append(turns, m.ID)
		}
	}
	if len(turns) == 0 {
		return nil
	}
	sent, err := o.Store.MessagesOfTurns(ctx, sandboxID, turns)
	if err != nil {
		return err
	}
	for i := range msgs {
		if s := sent[msgs[i].ID]; s != nil {
			msgs[i].MessageID, msgs[i].State, msgs[i].Client = s.ID, shownState(s.State), s.Client
		}
	}
	return nil
}

// CancelMessage takes a message back before the agent gets it: it is cancelled, or an error says what
// became of it. ErrTimeout: the runner that holds it did not answer, Message will tell.
func (o *Orchestrator) CancelMessage(ctx context.Context, sandboxID, id string) (*model.SentMessage, error) {
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	var got store.Recalled
	// Under the lock a message is given and a run finished under. A stop or a cancel of the run does
	// not take it: the run's row decides then.
	err = o.Store.WithTenantLock(ctx, conversationLock(sandboxID), func(ctx context.Context) error {
		for range 10 {
			got, err = o.Store.RecallMessage(ctx, store.Recall{SandboxID: sandboxID, MessageID: id, Holds: o.harnessInput(sb) == harness.InputACP,
				Without: withoutText, Line: withdrawn(sandboxID)})
			if err != nil {
				return err
			}
			o.publish(got.Events)
			if !got.Whole {
				return nil
			}
			r, err := o.Store.GetRun(ctx, got.RunID)
			if err != nil {
				return err
			}
			// What else the run was sent goes on in the next one.
			_, err = o.settleLeaving(ctx, r, store.Settle{RunID: r.ID, From: []model.RunStatus{model.RunQueued}, To: model.RunCancelled, FinishedAt: time.Now(),
				Events: []*model.Event{{SandboxID: sandboxID, RunID: r.ID, Type: model.EventRunCancel}, withdrawn(sandboxID)(r.ID, []int64{got.TurnID})}}, true)
			if err == nil {
				got.State = model.MessageCancelled
				return nil
			}
			if !errors.Is(err, store.ErrConflict) {
				return err
			}
		}
		return ErrConflict
	})
	if err != nil {
		return nil, err
	}
	if got.Outdated {
		return nil, ErrRecallOutdated
	}
	if got.Joined {
		return nil, fmt.Errorf("%w: the message waits as part of a run's task and cannot be taken out of it: cancel the run %s, or let it go on", ErrConflict, got.RunID)
	}
	deadline := time.Now().Add(recallWait)
	for state := got.State; ; {
		switch state {
		case model.MessageCancelled:
			return o.Message(ctx, sandboxID, id)
		case model.MessageTaken:
			return nil, ErrMessageTaken
		case model.MessageFailed:
			return nil, ErrMessageFailed
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("%w: the runner did not say whether it gave the message back: read the message", ErrTimeout)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		s, err := o.Store.GetMessage(ctx, sandboxID, id)
		if err != nil {
			return nil, err
		}
		state = s.State
	}
}

// AnswerRecall takes the runner's word on a message it was asked for.
func (o *Orchestrator) AnswerRecall(ctx context.Context, r *model.Run, event int64, done bool) error {
	evs, err := o.Store.AnswerRecall(ctx, r.ID, event, done, withdrawn(r.SandboxID))
	if err == nil {
		o.publish(evs)
	}
	return err
}

func withdrawn(sandboxID string) store.RecallLine {
	return func(runID string, turns []int64) *model.Event {
		return &model.Event{SandboxID: sandboxID, RunID: runID, Type: model.EventRunOutput,
			Data: harness.Undelivered(harness.Unprocessed, "The message was withdrawn before the agent received it.", turns).String()}
	}
}

// withoutText is store.Recall.Without: a task is messages joined by joinMessages and those added to it
// one after another (a text-mode harness), or the latter alone after a task that is nobody's message.
// Any other task is not taken apart: a text may occur in another one.
func withoutText(task string, texts []string, i int) (string, bool) {
	const sep = "\n\n"
	for joined := len(texts); joined > 0; joined-- {
		parts := append([]string{joinMessages(texts[:joined])}, texts[joined:]...)
		if strings.Join(parts, sep) != task {
			continue
		}
		if i >= joined {
			parts = slices.Delete(parts, i-joined+1, i-joined+2)
		} else if rest := slices.Delete(slices.Clone(texts[:joined]), i, i+1); len(rest) > 0 {
			parts[0] = joinMessages(rest)
		} else {
			parts = parts[1:]
		}
		return strings.Join(parts, sep), len(parts) > 0
	}
	if head, ok := strings.CutSuffix(task, sep+strings.Join(texts, sep)); ok {
		return strings.Join(append([]string{head}, slices.Delete(slices.Clone(texts), i, i+1)...), sep), true
	}
	return "", false
}

// WithoutCancelled is the input evs of a run without the messages cancelled since.
func (o *Orchestrator) WithoutCancelled(ctx context.Context, runID string, evs []*model.Event) ([]*model.Event, error) {
	list, err := o.Store.RunMessages(ctx, runID)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(evs, func(e *model.Event) bool {
		return e.Type == model.EventInput && slices.ContainsFunc(list, func(s *model.SentMessage) bool {
			return s.EventID == e.ID && s.State == model.MessageCancelled
		})
	}), nil
}

// withoutCancelled is the input evs of r, taken up to last, without what was cancelled. One the runner
// was asked for and did not give to the agent is cancelled with it.
func (o *Orchestrator) withoutCancelled(ctx context.Context, r *model.Run, evs []*model.Event, last int64, l *left) ([]*model.Event, error) {
	if len(evs) == 0 {
		return evs, nil
	}
	list, err := o.Store.RunMessages(ctx, r.ID)
	if err != nil {
		return nil, err
	}
	for _, s := range list {
		if s.State == model.MessageRecalled && s.EventID > last {
			l.messages.Cancelled = append(l.messages.Cancelled, s.EventID)
			l.lines = append(l.lines, withdrawn(r.SandboxID)(r.ID, []int64{s.EventID}))
			s.State = model.MessageCancelled
		}
	}
	return slices.DeleteFunc(evs, func(e *model.Event) bool {
		return slices.ContainsFunc(list, func(s *model.SentMessage) bool { return s.EventID == e.ID && s.State == model.MessageCancelled })
	}), nil
}
