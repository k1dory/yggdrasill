package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/model"
	"github.com/k1dory/acpx"
)

// turnsOf is each line of the output that is about a turn, as "type turn".
func turnsOf(t *testing.T, lines []string) (out []string) {
	t.Helper()
	for _, l := range lines {
		var v struct {
			Type string          `json:"type"`
			Turn json.RawMessage `json:"turn"`
		}
		if json.Unmarshal([]byte(l), &v) != nil {
			continue
		}
		switch v.Type {
		case "acp.turn_start", "acp.message", "acp.turn_end", "usage":
			out = append(out, v.Type+" "+string(v.Turn))
		}
	}
	return out
}

// Everything a run writes in a turn names the turn and what it answers: the task, the message sent
// after it, or, in a run that goes on after a rollout, the turn it interrupted.
func TestLinesNameTheirTurn(t *testing.T) {
	for name, c := range map[string]struct {
		run   *model.Run
		first string
	}{
		"a task":          {&model.Run{ID: "run_a", Task: "go"}, `{"n":1,"task":true}`},
		"after a rollout": {&model.Run{ID: "run_b", Task: "go", ResumeOf: "run_a", Mode: model.RunResume}, `{"n":1,"resumes":"run_a"}`},
	} {
		t.Run(name, func(t *testing.T) {
			_, cp, cl := setupACP(t, "")
			if code := runACP(t, cl, c.run); code != 0 {
				t.Fatalf("exit %d: %q", code, cp.lines)
			}
			var want []string
			for _, turn := range []string{c.first, `{"n":2,"inputs":[1]}`} {
				for _, typ := range []string{"acp.turn_start", "acp.message", "acp.message", "usage", "acp.turn_end"} {
					want = append(want, typ+" "+turn)
				}
			}
			if got := turnsOf(t, cp.lines); !slices.Equal(got, want) {
				t.Fatalf("got\n%q\nwant\n%q", got, want)
			}
		})
	}
}

// A message the agent takes into the turn in progress is named from then on, at the latest by the
// end of the turn, also when the agent ends the turn before it answers the offer.
func TestAMessageThatJoinsATurnIsNamed(t *testing.T) {
	clearACPEnv(t)
	var sink inputSink
	offered, ended := make(chan struct{}), make(chan struct{})
	conn := &coreConn{steer: func(string) acpx.SteerOutcome { close(offered); <-ended; return acpx.SteerInjected }}
	conn.prompt = func(int, string) (acp.PromptResponse, error) {
		_ = sink.(*promptQueue).SendMessage(promptMessage{id: 7, text: "more"})
		<-offered
		defer close(ended)
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	marks := &turnMarks{}
	var mu sync.Mutex
	var lines []string
	emit := func(l string) { mu.Lock(); lines = append(lines, marks.stamp(l)); mu.Unlock() }
	driveACP(t.Context(), conn, &acpClient{emit: emit, marks: marks}, &model.Run{Task: "task"}, emit, newChat("acp", chatIdle()), func(s inputSink) {
		sink = s
		go func() { <-ended; _ = s.Close() }()
	})
	got := turnsOf(t, lines)
	if want := []string{`acp.turn_start {"n":1,"task":true}`, `acp.turn_end {"n":1,"task":true,"inputs":[7]}`}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestStampKeepsTheLine(t *testing.T) {
	var none *turnMarks
	none.begin(taskTurn(&model.Run{}))
	m := &turnMarks{}
	for _, l := range []string{`{"type":"usage"}`, "stderr", `{"level":"warn"}`} {
		if none.stamp(l) != l || m.stamp(l) != l {
			t.Fatalf("%s is marked outside a turn", l)
		}
	}
	m.begin(taskTurn(&model.Run{}))
	for l, want := range map[string]string{
		`{"type":"usage"}`: `{"type":"usage","turn":{"n":1,"task":true}}`,
		"stderr":           "stderr",
		`{"level":"warn"}`: `{"level":"warn"}`,
	} {
		if got := m.stamp(l); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
	m.end()
	if l := fmt.Sprint(m.stamp(`{"type":"usage"}`)); l != `{"type":"usage"}` {
		t.Fatalf("marked after the turn: %s", l)
	}
}
