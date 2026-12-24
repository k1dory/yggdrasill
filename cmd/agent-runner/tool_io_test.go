package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// toolCall is one call as an agent reports it: created without its arguments, then these, then a
// result that grows, then the end.
func toolCall(t *testing.T, keep string, env ...string) []harness.ACPLine {
	t.Helper()
	clearACPEnv(t)
	t.Setenv("CERT_DIR", t.TempDir())
	t.Setenv("HARNESS_TOOL_IO", keep)
	line := 7
	status := func(s acp.ToolCallStatus) *acp.ToolCallStatus { return &s }
	text := func(s string) []acp.ToolCallContent { return []acp.ToolCallContent{acp.ToolContent(acp.TextBlock(s))} }
	cl := &acpClient{tools: newToolIO(env)}
	conn := &coreConn{prompt: func(int, string) (acp.PromptResponse, error) {
		for _, u := range []acp.SessionUpdate{
			{ToolCall: &acp.SessionUpdateToolCall{ToolCallId: "t1", Title: "Run", Status: acp.ToolCallStatusPending, RawInput: map[string]any{}}},
			{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", RawInput: map[string]any{"command": "login --with hunter2hunter2", "list": []any{"hunter2hunter2"}},
				Locations: []acp.ToolCallLocation{{Path: "/workspace/a.go", Line: &line}}}},
			{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Status: status(acp.ToolCallStatusInProgress), Content: text("one")}},
			{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Content: text("one\nhunter2hunter2 " + strings.Repeat("x", 20<<10))}},
			{ToolCallUpdate: &acp.SessionToolCallUpdate{ToolCallId: "t1", Status: status(acp.ToolCallStatusCompleted)}},
		} {
			_ = cl.SessionUpdate(t.Context(), acp.SessionNotification{Update: u})
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}}
	_, lines := runCore(t, conn, cl, &model.Run{Task: "go"})
	var out []harness.ACPLine
	for _, l := range lines {
		var v harness.ACPLine
		if strings.Contains(l, `"acp.tool_`) && json.Unmarshal([]byte(l), &v) == nil {
			if strings.Contains(l, "hunter2") {
				t.Errorf("a known secret is written: %.200s", l)
			}
			out = append(out, v)
		}
	}
	if len(out) != 3 {
		t.Fatalf("%d lines, want 3: the call and its two statuses: %+v", len(out), out)
	}
	return out
}

func TestACPToolCallsAreKeptAsTheProfileSays(t *testing.T) {
	const input = `{"command":"login --with [masked]","list":["[masked]"]}`
	full := toolCall(t, "full", "DB_PASSWORD=hunter2hunter2")
	if string(full[1].Input) != input || len(full[1].Locations) != 1 || full[1].Locations[0].Path != "/workspace/a.go" || *full[1].Locations[0].Line != 7 {
		t.Fatalf("the arguments go with the next status: %+v", full[1])
	}
	if full[0].Input != nil || full[1].Output != nil || full[2].Input != nil {
		t.Fatalf("a field is written once, the result at the end: %+v", full)
	}
	var out string
	if err := json.Unmarshal(full[2].Output, &out); err != nil || !full[2].OutputTruncated || !strings.HasPrefix(out, "one\n[masked] xxx") || len(full[2].Output) > harness.MaxToolField {
		t.Fatalf("result: %v, truncated %v, %d bytes", err, full[2].OutputTruncated, len(full[2].Output))
	}
	if l := toolCall(t, "input", "DB_PASSWORD=hunter2hunter2"); string(l[1].Input) != input || l[2].Output != nil {
		t.Fatalf("input only: %+v", l)
	}
	for _, keep := range []string{"", "off", "everything"} {
		for _, l := range toolCall(t, keep) {
			if l.Input != nil || l.Output != nil || l.Locations != nil {
				t.Fatalf("%q keeps %+v", keep, l)
			}
		}
	}
}

func TestKnownSecretsAreMasked(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CERT_DIR", dir)
	t.Setenv("HARNESS_TOOL_IO", "full")
	const keyLine = "MC4CAQAwBQYDK2VwBCIEIBogusBogusBogusBogusBogus"
	if err := os.WriteFile(filepath.Join(dir, "tls.key"), []byte("-----BEGIN PRIVATE KEY-----\n"+keyLine+"\n-----END PRIVATE KEY-----\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), []byte("-----BEGIN CERTIFICATE-----\npubliclyvisiblepubliclyvisiblepublic\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tools := newToolIO([]string{"GH_TOKEN=tok\"en/value", "INDEX=https://me:s3cretpass@pypi.example.com/x", "SHORT_TOKEN=abc",
		"TOKEN_FILE=/etc/some/file", "HARNESS_AUTH_METHOD=some-api-key", "PLAIN=ordinary-value",
		"GIT_AUTHOR_NAME=Alice Example", "GIT_AUTHOR_EMAIL=alice@example.com", "CA_AUTHORITY=authority.example", "SSH_AUTH_SOCK=/run/agent.sock",
		"NPM_AUTH=npm-value-1", "OAUTH_CODE=oauth-value-1", "BASICAUTH=basic-value-1", "PROXY_AUTHORIZATION=proxy-value-1"})
	for in, want := range map[string]string{
		`raw tok"en/value`:                         "raw [masked]",
		`{"a":"tok\"en/value"}`:                    `{"a":"[masked]"}`,
		"tok%22en%2Fvalue":                         "[masked]",
		"https://me:s3cretpass@pypi.example.com/x": "https://me:[masked]@pypi.example.com/x",
		"Author: Alice Example <alice@example.com> authority.example /run/agent.sock": "Author: Alice Example <alice@example.com> authority.example /run/agent.sock",
		"npm-value-1 oauth-value-1 basic-value-1 proxy-value-1":                       "[masked] [masked] [masked] [masked]",
		keyLine: "[masked]",
		"abc /etc/some/file some-api-key ordinary-value publiclyvisiblepubliclyvisiblepublic": "abc /etc/some/file some-api-key ordinary-value publiclyvisiblepubliclyvisiblepublic",
	} {
		if got := tools.text(in); got != want {
			t.Errorf("%s: %s, want %s", in, got, want)
		}
	}
}

// A stream-json harness writes its tool calls itself: its lines are masked when they are asked for.
func TestStreamJSONLinesAreMasked(t *testing.T) {
	for keep, want := range map[string]string{"full": "token is [masked]", "": "token is s3cr3tvalue"} {
		t.Run("tool_io "+keep, func(t *testing.T) {
			t.Setenv("HARNESS_TOOL_IO", keep)
			t.Setenv("MY_TOKEN", "s3cr3tvalue")
			s := &conversationServer{input: func(id int64, _ []string) []model.Event {
				return after([]model.Event{{ID: 5, Type: model.EventRunClose}}, id)
			}}
			serveConversation(t, s, `echo "token is $MY_TOKEN"; cat >/dev/null`, "600")
			if !s.said(want) {
				t.Fatalf("output %q", s.output)
			}
		})
	}
}
