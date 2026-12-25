package integration

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// runOfACall: through the real gateway an upstream learns the run and the chat only of a run of this
// sandbox that is in progress, whatever the sandbox sends, behind the MCP proxy and without it.
func runOfACall(t *testing.T, st store.Store, sb *model.Sandbox, running string, agent *http.Client, get func(*http.Client, string, string, map[string]string) (int, map[string]string, string)) {
	ctx, now := t.Context(), time.Now()
	put := func(id, sandbox, chat string, status model.RunStatus) {
		if err := st.CreateRun(ctx, &model.Run{ID: id, SandboxID: sandbox, Tenant: sb.Tenant, Slug: sb.Slug, Task: "t", ChatID: chat, Status: status, CreatedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	put("run_in_chat", sb.ID, "chat_1", model.RunRunning)
	put("run_waits", sb.ID, "", model.RunQueued)
	put("run_over", sb.ID, "", model.RunDone)
	put("run_elsewhere", "sb_other", "", model.RunRunning)
	for _, url := range []string{"https://mcp.example.com/mcp", "https://git.example.com/org/repo.git/info/refs"} {
		for claim, chat := range map[string]string{running: "main", "run_in_chat": "chat_1", "run_waits": "", "run_over": "", "run_elsewhere": "", "run_none": "", "": ""} {
			h := map[string]string{"X-Agent-Run": "forged", "X-Agent-Chat": "forged"}
			run := ""
			if claim != "" {
				h["X-Sandbox-Run"] = claim
			}
			if chat != "" {
				run = claim
			}
			code, seen, raw := get(agent, "GET", url, h)
			if code != 200 || seen["h:X-Agent-Run"] != run || seen["h:X-Agent-Chat"] != chat || seen["h:X-Sandbox-Run"] != "" || seen["h:X-Agent-Sandbox"] != sb.ID || strings.Contains(raw, "http.reverse_proxy") {
				t.Errorf("%s says %q: %d %s", url, claim, code, raw)
			}
		}
	}
}
