package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"

	"agent-sandbox/internal/harness"
)

// The shipped claude-acp profile, a full turn: the real adapter (and the Claude Code it carries)
// takes a message through the runner, calls the Messages API of a gateway that requires the pod's
// client certificate, and the answer only that gateway knew comes back into the transcript with
// the turn's usage. Nothing is paid for: the gateway is the test's. Runs in the agent image's
// check (hack/ci/images.sh) or with CLAUDE_AGENT_ACP_TEST_BIN.
func TestACPClaudeExampleAnswersThroughTheGateway(t *testing.T) {
	bin := os.Getenv("CLAUDE_AGENT_ACP_TEST_BIN")
	if bin == "" && os.Getenv("ACP_TEST_NETWORK") == "none" {
		bin, _ = exec.LookPath("claude-agent-acp")
	}
	if bin == "" {
		t.Skip("set CLAUDE_AGENT_ACP_TEST_BIN to run the Claude model-call test (it runs by itself in the agent image's check)")
	}
	if runOfflineInNetns(t) {
		return
	}
	handler, check := systemPromptRecorder(anthropicAnswer("pong-from-the-gateway"))
	lines, seen := modelCallThroughGateway(t, "environment-claude-acp.yaml", "claude-agent-acp", bin, "api.anthropic.com", handler,
		func(string) map[string]string {
			return map[string]string{
				"SANDBOX_INSTRUCTIONS": instructionMarker,
				// The bridge on loopback, as nothing here resolves the host to the gateway; no login.
				"ANTHROPIC_BASE_URL":   "http://" + gatewayBridgeAddr + "/https/api.anthropic.com",
				"ANTHROPIC_AUTH_TOKEN": "", "CLAUDE_CODE_OAUTH_TOKEN": "",
			}
		})
	assertAnswered(t, lines, seen, "pong-from-the-gateway", "api.anthropic.com")
	for _, r := range seen {
		if r.Path == "/v1/messages" && r.APIKey != "placeholder-the-gateway-injects-the-real-key" {
			t.Fatalf("the model call carried %q, not the profile's placeholder key", r.APIKey)
		}
	}
	check(t)
	assertTurnUsage(t, lines)
}

// responsesAnswer is an OpenAI Responses API that always answers text, streamed as Codex asks.
func responsesAnswer(text string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/responses") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":{"message":"not here"}}`)
			return
		}
		t, _ := json.Marshal(text)
		item := `{"type":"message","id":"msg_test","role":"assistant","status":"completed","content":[{"type":"output_text","text":` + string(t) + `,"annotations":[]}]}`
		w.Header().Set("Content-Type", "text/event-stream")
		for _, data := range []string{
			`{"type":"response.created","response":{"id":"resp_test","object":"response","status":"in_progress","output":[]}}`,
			`{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_test","role":"assistant","status":"in_progress","content":[]}}`,
			`{"type":"response.output_text.delta","item_id":"msg_test","output_index":0,"content_index":0,"delta":` + string(t) + `}`,
			`{"type":"response.output_item.done","output_index":0,"item":` + item + `}`,
			`{"type":"response.completed","response":{"id":"resp_test","object":"response","status":"completed","output":[` + item + `],"usage":{"input_tokens":5,"input_tokens_details":{"cached_tokens":0},"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0},"total_tokens":8}}}`,
		} {
			var ev struct {
				Type string `json:"type"`
			}
			_ = json.Unmarshal([]byte(data), &ev)
			fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, data)
			w.(http.Flusher).Flush()
		}
	})
}

// assertTurnUsage checks that the turn's tokens were recorded: what GET /v1/usage adds up.
func assertTurnUsage(t *testing.T, lines []string) {
	t.Helper()
	for _, l := range lines {
		if u, _, ok := harness.ParseUsage(l); ok && u.OutputTokens > 0 {
			return
		}
	}
	t.Fatalf("the turn recorded no usage:\n%s", strings.Join(lines, "\n"))
}
