package main

import (
	"encoding/json"
	"strings"
	"sync"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// turnMarks writes on every line of a turn whose turn it is (harness.Turn): a run holds many
// messages, and a reader that starts anywhere in its output is told which one a line answers.
// nil marks nothing.
type turnMarks struct {
	mu   sync.Mutex
	n    int
	turn *harness.Turn // the turn in progress
}

// begin starts the run's next turn.
func (t *turnMarks) begin(of harness.Turn) int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n++
	of.N = t.n
	t.turn = &of
	return t.n
}

// join adds a message the turn in progress took.
func (t *turnMarks) join(input int64) {
	if t == nil || input == 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.turn != nil {
		t.turn.Inputs = append(t.turn.Inputs[:len(t.turn.Inputs):len(t.turn.Inputs)], input)
	}
}

func (t *turnMarks) end() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.turn = nil
	t.mu.Unlock()
}

// stamp is line, a JSON object, with the turn in progress as its last field: what looks for a line by
// its beginning still finds it.
func (t *turnMarks) stamp(line string) string {
	if t == nil || !strings.HasPrefix(line, `{"type":`) || !strings.HasSuffix(line, "}") {
		return line
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.turn == nil {
		return line
	}
	b, err := json.Marshal(t.turn)
	if err != nil {
		return line
	}
	return line[:len(line)-1] + `,"turn":` + string(b) + "}"
}

// taskTurn is the turn of the run's first prompt.
func taskTurn(run *model.Run) harness.Turn {
	if resumesTurn(run) {
		return harness.Turn{Resumes: run.ResumeOf}
	}
	return harness.Turn{Task: true}
}

// resumesTurn: the run goes on with what a rollout interrupted; its task is not a new message.
func resumesTurn(run *model.Run) bool { return run.ResumeOf != "" && run.Mode != model.RunMessage }
