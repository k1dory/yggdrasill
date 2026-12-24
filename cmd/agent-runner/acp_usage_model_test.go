package main

import (
	"slices"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// A usage record names the model the session ran on: the one the agent says is selected, also
// when it is not the profile's or changes during the conversation; the profile's when the agent
// offers no choice of model.
func TestACPUsageNamesTheModel(t *testing.T) {
	clearACPEnv(t)
	t.Setenv("SANDBOX_MODEL", "small")
	options := func(current string, offered ...string) []acp.SessionConfigOption {
		return []acp.SessionConfigOption{selectOption("model", acp.SessionConfigOptionCategoryModel, current, offered...)}
	}
	for name, c := range map[string]struct {
		options  []acp.SessionConfigOption
		switched []acp.SessionConfigOption // announced during the second turn
		want     []string
	}{
		"the profile's, as the agent calls it":   {options: options("vendor/big", "vendor/big", "vendor/small"), want: []string{"vendor/small", "vendor/small"}},
		"the agent does not offer the profile's": {options: options("other", "other"), want: []string{"other", "other"}},
		"changed during the conversation":        {options: options("small", "small", "big"), switched: options("big", "small", "big"), want: []string{"small", "big"}},
		"no choice of model":                     {want: []string{"small", "small"}},
	} {
		t.Run(name, func(t *testing.T) {
			cl := &acpClient{}
			conn := &coreConn{newRes: acp.NewSessionResponse{ConfigOptions: c.options}}
			conn.prompt = func(n int, _ string) (acp.PromptResponse, error) {
				if n == 1 && c.switched != nil {
					_ = cl.SessionUpdate(t.Context(), acp.SessionNotification{Update: acp.SessionUpdate{
						ConfigOptionUpdate: &acp.SessionConfigOptionUpdate{ConfigOptions: c.switched}}})
				}
				return acp.PromptResponse{StopReason: acp.StopReasonEndTurn, Usage: &acp.Usage{InputTokens: 5, OutputTokens: 1, TotalTokens: 6}}, nil
			}
			_, lines := runCore(t, conn, cl, &model.Run{Task: "a"}, "b")
			var got []string
			for _, l := range lines {
				if u, _, ok := harness.ParseUsage(l); ok {
					got = append(got, u.Model)
				}
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("models %q, want %q", got, c.want)
			}
		})
	}
}
