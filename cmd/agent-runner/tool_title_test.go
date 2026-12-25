package main

import (
	"encoding/json"
	"strings"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// Claude's shell call is "Terminal" until its arguments are there, then the command, while it runs.
// The command is an argument: it is written where these are kept, and masked like them.
func TestTitleOfARunningCommand(t *testing.T) {
	for keep, want := range map[string][]string{
		"":      {"acp.tool_call Terminal pending", "acp.tool_update  completed"},
		"input": {"acp.tool_call Terminal pending", "acp.tool_update login [masked] ", "acp.tool_update  completed"},
		"full":  {"acp.tool_call Terminal pending", "acp.tool_update login [masked] ", "acp.tool_update  completed"},
	} {
		t.Run("tool_io "+keep, func(t *testing.T) {
			clearACPEnv(t)
			t.Setenv("CERT_DIR", t.TempDir())
			t.Setenv("HARNESS_TOOL_IO", keep)
			title, done := "login hunter2hunter2", acp.ToolCallStatusCompleted
			input := map[string]any{"command": title}
			cl := &acpClient{tools: newToolIO([]string{"DB_PASSWORD=hunter2hunter2"})}
			conn := &coreConn{prompt: func(int, string) (acp.PromptResponse, error) {
				for _, u := range []acp.SessionUpdate{
					{ToolCall: &acp.SessionUpdateToolCall{ToolCallId: "t1", Title: "Terminal", Status: acp.ToolCallStatusPending, RawInput: map[string]any{}}},
					{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Title: &title, RawInput: input}},
					{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Title: &title, RawInput: input}},
					{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Status: &done}},
				} {
					_ = cl.SessionUpdate(t.Context(), acp.SessionNotification{Update: u})
				}
				return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
			}}
			_, lines := runCore(t, conn, cl, &model.Run{Task: "go"})
			var got []string
			for _, l := range lines {
				var v harness.ACPLine
				if strings.Contains(l, `"acp.tool_`) && json.Unmarshal([]byte(l), &v) == nil {
					got = append(got, v.Type+" "+v.Title+" "+v.Status)
				}
				if strings.Contains(l, "hunter2") || keep == "" && strings.Contains(l, "login") {
					t.Errorf("the arguments are written: %s", l)
				}
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("lines %q, want %q", got, want)
			}
		})
	}
}
