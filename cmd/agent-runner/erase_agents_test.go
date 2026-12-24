package main

import (
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// The sessions of the real agents, after one turn through the runner: the agent continues the
// session, and once it is erased it cannot. They run in the agent images' check, or with the
// program named by the variable. Another version of an agent that keeps or deletes its sessions
// elsewhere fails here.

func TestEraseSessionOfClaude(t *testing.T) {
	eraseRealSession(t, "environment-claude-acp.yaml", "claude-agent-acp", "", "CLAUDE_AGENT_ACP_TEST_BIN", "api.anthropic.com", anthropicAnswer("pong"),
		func(string) map[string]string {
			return map[string]string{"ANTHROPIC_BASE_URL": "http://" + gatewayBridgeAddr + "/https/api.anthropic.com",
				"ANTHROPIC_AUTH_TOKEN": "", "CLAUDE_CODE_OAUTH_TOKEN": ""}
		})
}

func TestEraseSessionOfCodex(t *testing.T) {
	eraseRealSession(t, "environment-codex-acp.yaml", "codex-acp", "", "CODEX_ACP_TEST_BIN", "api.openai.com", responsesAnswer("pong"),
		func(home string) map[string]string {
			return map[string]string{"CODEX_HOME": filepath.Join(home, ".codex")}
		})
}

func TestEraseSessionOfOpenCode(t *testing.T) {
	eraseRealSession(t, "environment-opencode-acp.yaml", "opencode", " acp", "OPENCODE_TEST_BIN", "api.anthropic.com", anthropicAnswer("pong"),
		func(string) map[string]string { return nil })
}

func TestEraseSessionOfHermes(t *testing.T) {
	eraseRealSession(t, "environment-hermes-acp.yaml", "hermes", " acp", "HERMES_TEST_BIN", "api.anthropic.com", anthropicAnswer("pong"),
		func(home string) map[string]string {
			return map[string]string{"HERMES_HOME": filepath.Join(home, ".hermes")}
		})
}

func eraseRealSession(t *testing.T, example, program, args, binEnv, host string, api http.Handler, extra func(home string) map[string]string) {
	bin := os.Getenv(binEnv)
	if bin == "" && os.Getenv("ACP_TEST_NETWORK") == "none" {
		bin, _ = exec.LookPath(program)
	}
	if bin == "" {
		t.Skipf("set %s to run this check (it runs by itself in the agent images' check)", binEnv)
	}
	if runOfflineInNetns(t) {
		return
	}
	lines, _ := modelCallThroughGateway(t, example, program, bin, host, api, extra)
	id := ""
	for _, l := range lines {
		if s, ok := harness.ParseSession(l); ok {
			id = s
		}
	}
	if id == "" {
		t.Fatalf("no session in\n%s", strings.Join(lines, "\n"))
	}
	home := os.Getenv("HOME")
	var env []string
	for k, v := range extra(home) {
		env = append(env, k+"="+v)
	}
	loads := func() bool {
		_, fresh, _, _ := openRealACP(t, noNetwork(t), `"`+bin+`"`+args, home, env, &model.Run{ID: "run_next", ResumeOf: "run_model", Session: id, Mode: model.RunMessage})
		return !fresh
	}
	if !loads() {
		t.Fatalf("session %s is not continued before it is erased: the check shows nothing", id)
	}
	for range 2 { // the second time there is nothing to erase
		if err := (&eraser{}).eraseSession(t.Context(), home, id); err != nil {
			t.Fatal(err)
		}
	}
	if loads() {
		t.Fatalf("session %s is still there", id)
	}
}
