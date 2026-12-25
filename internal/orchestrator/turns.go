package orchestrator

import (
	"context"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// turnNames finds which messages the turns of a page answer, each asked for once.
type turnNames struct {
	store store.Store
	sent  map[int64]*model.SentMessage // by the user turn that shows the message
	tasks map[string][]string          // of a run's own task
	cut   map[string][]string          // of the turn in which a run was interrupted
}

// nameTurns fills in Turn.MessageIDs; lines are the turns as the runner wrote them, by event.
func (o *Orchestrator) nameTurns(ctx context.Context, sandboxID string, msgs []model.Message, lines map[int64]*harness.Turn) error {
	if len(lines) == 0 {
		return nil
	}
	n := &turnNames{store: o.Store, tasks: map[string][]string{}, cut: map[string][]string{}}
	var inputs []int64
	for _, t := range lines {
		inputs = append(inputs, t.Inputs...)
	}
	if err := n.load(ctx, sandboxID, inputs); err != nil {
		return err
	}
	for i := range msgs {
		t := lines[msgs[i].ID]
		if t == nil {
			continue
		}
		ids, err := n.of(ctx, sandboxID, msgs[i].RunID, msgs[i].ID, t, 0)
		if err != nil {
			return err
		}
		msgs[i].Turn = &model.MessageTurn{N: t.N, MessageIDs: append([]string{}, ids...), Resumes: t.Resumes}
	}
	return nil
}

func (n *turnNames) load(ctx context.Context, sandboxID string, inputs []int64) (err error) {
	if len(inputs) > 0 {
		n.sent, err = n.store.MessagesOfTurns(ctx, sandboxID, inputs)
	}
	return err
}

// maxResumed bounds the chain of rollouts that interrupted one turn.
const maxResumed = 20

// of is the messages the turn t of run answers, in the order the agent got them. at: an event of it.
func (n *turnNames) of(ctx context.Context, sandboxID, run string, at int64, t *harness.Turn, depth int) (ids []string, err error) {
	switch {
	case t.Resumes != "" && depth < maxResumed:
		if ids, err = n.interrupted(ctx, sandboxID, t.Resumes, at, depth+1); err != nil {
			return nil, err
		}
	case t.Task:
		if ids, err = n.task(ctx, run); err != nil {
			return nil, err
		}
	}
	ids = ids[:len(ids):len(ids)]
	for _, input := range t.Inputs {
		if s := n.sent[input]; s != nil {
			ids = append(ids, s.ID)
		}
	}
	return ids, nil
}

func (n *turnNames) task(ctx context.Context, run string) ([]string, error) {
	if ids, ok := n.tasks[run]; ok {
		return ids, nil
	}
	list, err := n.store.RunMessages(ctx, run)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, s := range list {
		if s.EventID == 0 && s.State != model.MessageCancelled {
			ids = append(ids, s.ID)
		}
	}
	n.tasks[run] = ids
	return ids, nil
}

// interrupted is the messages of the turn a rollout cut short in run, none when it was between two.
func (n *turnNames) interrupted(ctx context.Context, sandboxID, run string, before int64, depth int) ([]string, error) {
	if ids, ok := n.cut[run]; ok {
		return ids, nil
	}
	line, err := n.store.LastTurnLine(ctx, sandboxID, run, before)
	if err != nil {
		return nil, err
	}
	var ids []string
	if t := harness.TurnOf(line); t != nil && !harness.TurnOver(line) {
		more := &turnNames{store: n.store, tasks: n.tasks, cut: n.cut}
		if err := more.load(ctx, sandboxID, t.Inputs); err != nil {
			return nil, err
		}
		if ids, err = more.of(ctx, sandboxID, run, before, t, depth); err != nil {
			return nil, err
		}
	}
	n.cut[run] = ids
	return ids, nil
}
