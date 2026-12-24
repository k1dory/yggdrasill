package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// modelConn is an agent that offers models and records, for each prompt, the one it worked on.
type modelConn struct {
	*coreConn
	mu     sync.Mutex
	models []string
	now    string
	worked []string // "model: prompt"
	onTurn func(n int)
}

func newModelConn(models ...string) *modelConn {
	c := &modelConn{coreConn: &coreConn{}, models: models, now: models[0]}
	c.newRes.ConfigOptions = c.options()
	return c
}

func (c *modelConn) options() []acp.SessionConfigOption {
	return []acp.SessionConfigOption{selectOption("model", acp.SessionConfigOptionCategoryModel, c.now, c.models...)}
}

func (c *modelConn) SetSessionConfigOption(_ context.Context, p acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if p.ValueId.Value == "declined" {
		return acp.SetSessionConfigOptionResponse{}, errors.New("no access to it")
	}
	c.now = string(p.ValueId.Value)
	return acp.SetSessionConfigOptionResponse{ConfigOptions: c.options()}, nil
}

func (c *modelConn) Prompt(_ context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	c.mu.Lock()
	n := len(c.worked)
	c.worked = append(c.worked, c.now+": "+p.Prompt[0].Text.Text)
	c.mu.Unlock()
	if c.onTurn != nil {
		c.onTurn(n)
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn, Usage: &acp.Usage{InputTokens: 10, OutputTokens: 1, TotalTokens: 11}}, nil
}

// converse runs a conversation whose messages all come during its first turn.
func converse(t *testing.T, conn *modelConn, run *model.Run, msgs ...promptMessage) (code int, lines []string) {
	t.Helper()
	var mu sync.Mutex
	emit := func(l string) { mu.Lock(); lines = append(lines, l); mu.Unlock() }
	sent := make(chan struct{})
	conn.onTurn = func(n int) {
		if n == 0 {
			<-sent
		}
	}
	code = driveACP(t.Context(), conn, &acpClient{emit: emit}, run, emit, newChat(harness.InputACP, chatIdle()), func(sink inputSink) {
		log := &inputLog{}
		for _, m := range msgs {
			if err := log.sendMessage(sink, m); err != nil {
				t.Error(err)
			}
		}
		_ = sink.Close()
		close(sent)
	})
	return code, lines
}

func modelLines(t *testing.T, lines []string) (out []string) {
	t.Helper()
	for _, l := range lines {
		var a harness.ACPLine
		if json.Unmarshal([]byte(l), &a) == nil && a.Type == harness.ACPModel {
			out = append(out, fmt.Sprintf("%s %s %v", a.Outcome, a.Model, a.Messages))
		}
	}
	return out
}

func TestMessagesChangeTheModelBetweenTurns(t *testing.T) {
	clearACPEnv(t)
	t.Setenv("SANDBOX_MODEL", "small")
	conn := newModelConn("small", "big")
	code, lines := converse(t, conn, &model.Run{Task: "task"},
		promptMessage{id: 1, text: "one", model: "big"}, promptMessage{id: 2, text: "two", model: "big"}, promptMessage{id: 3, text: "three"})
	if want := []string{"small: task", "big: one", "big: two", "small: three"}; code != 0 || !slices.Equal(conn.worked, want) {
		t.Fatalf("exit %d, worked on %q, want %q", code, conn.worked, want)
	}
	if got, want := modelLines(t, lines), []string{"selected big []", "selected small []"}; !slices.Equal(got, want) {
		t.Fatalf("the conversation says %q, want %q", got, want)
	}
	// The usage of a turn names the model that worked on it: money is counted by it.
	r := &model.Run{}
	for _, l := range lines {
		if u, _, ok := harness.ParseUsage(l); ok {
			r.AddUsage(u)
		}
	}
	by := map[string]int64{}
	for _, u := range r.UsageByModel {
		by[u.Model] = u.InputTokens
	}
	if len(by) != 2 || by["small"] != 20 || by["big"] != 20 {
		t.Fatalf("usage by model %+v of %+v", r.UsageByModel, r.Usage)
	}
}

// What asked for a model the agent cannot be put on is not answered by another one.
func TestARefusedModelIsSaidAndTheMessageSkipped(t *testing.T) {
	for _, bad := range []string{"declined", "unknown"} {
		t.Run(bad, func(t *testing.T) {
			clearACPEnv(t)
			t.Setenv("SANDBOX_MODEL", "small")
			conn := newModelConn("small", "big", "declined")
			code, lines := converse(t, conn, &model.Run{Task: "task"},
				promptMessage{id: 7, text: "for " + bad, model: bad}, promptMessage{id: 8, text: "next", model: "big"})
			if want := []string{"small: task", "big: next"}; code != 0 || !slices.Equal(conn.worked, want) {
				t.Fatalf("exit %d, worked on %q, want %q", code, conn.worked, want)
			}
			if got, want := modelLines(t, lines), []string{"refused " + bad + " [7]", "selected big []"}; !slices.Equal(got, want) {
				t.Fatalf("the conversation says %q, want %q", got, want)
			}

			conn = newModelConn("small", "declined")
			code, lines = converse(t, conn, &model.Run{Task: "task", RequestedModel: bad})
			if code == 0 || len(conn.worked) != 0 || !slices.Equal(modelLines(t, lines), []string{"refused " + bad + " []"}) {
				t.Fatalf("a run on %s: exit %d, worked on %q, %q", bad, code, conn.worked, modelLines(t, lines))
			}
		})
	}
}

// A message for another model does not join the turn in progress, one for the same model does.
func TestAMessageForAnotherModelIsNotSteered(t *testing.T) {
	q := newPromptQueue()
	steered := make(chan string, 4)
	q.setSteer(func(text string) bool { steered <- text; return true })
	q.turnFor("big")
	q.setTurn(true)
	_ = q.SendMessage(promptMessage{text: "same", model: "big"})
	_ = q.SendMessage(promptMessage{text: "other"})
	_ = q.Close()
	if m, ok := q.nextMessage(t.Context()); !ok || m.text != "other" {
		t.Fatalf("waiting: %+v %v", m, ok)
	}
	if got := <-steered; got != "same" || len(steered) != 0 {
		t.Fatalf("steered %q and %d more", got, len(steered))
	}
}

// Any other harness is started on the model the run asks for.
func TestARunStartsItsHarnessOnTheRequestedModel(t *testing.T) {
	for requested, want := range map[string]string{"": "small small", "big": "big big"} {
		out := filepath.Join(t.TempDir(), "out")
		_, _, c := setupACP(t, "")
		t.Setenv("HARNESS_INPUT", "")
		t.Setenv("ACP_FAKE_AGENT", "")
		t.Setenv("SANDBOX_MCP_SERVERS", "")
		t.Setenv("HARNESS_CMD", `echo "$SANDBOX_MODEL $ANTHROPIC_MODEL" > "`+out+`"`)
		t.Setenv("SANDBOX_MODEL", "small")
		t.Setenv("ANTHROPIC_MODEL", "small")
		if code := execute(t.Context(), c, &model.Run{ID: "run_m", Task: "x", RequestedModel: requested}); code != 0 {
			t.Fatalf("exit %d", code)
		}
		b, err := os.ReadFile(out)
		if err != nil || strings.TrimSpace(string(b)) != want {
			t.Fatalf("asked for %q: started with %q (%v), want %q", requested, b, err, want)
		}
	}
}
