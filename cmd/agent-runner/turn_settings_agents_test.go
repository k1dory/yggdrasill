package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// What a message's permissions and instructions do with the real agents: they run in the agent
// images' check, with no network and a scripted model that calls one tool. A version of an agent
// that stops asking fails here.

// toolModel answers one request of a turn with a call of a tool, and everything else with text.
type toolModel struct {
	mu     sync.Mutex
	n      int
	tool   string // "": text only
	input  any    // apply_patch: the patch
	turn   string // the turn's prompt: a request without it is the agent's own (a title)
	bodies []string
}

func (m *toolModel) next(turn, tool string, input any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.turn, m.tool, m.input, m.bodies = turn, tool, input, nil
}

func (m *toolModel) sent() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return strings.Join(m.bodies, "\n")
}

// offered: some request of the turn had the tool.
func (m *toolModel) offered(tool string) bool { return strings.Contains(m.sent(), `"name":"`+tool+`"`) }

func (m *toolModel) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	m.mu.Lock()
	m.bodies = append(m.bodies, string(body))
	responses := strings.HasSuffix(r.URL.Path, "/responses")
	call := m.tool != "" && strings.Contains(string(body), m.turn) && (responses || strings.Contains(string(body), `"name":"`+m.tool+`"`))
	tool, input := m.tool, m.input
	if call {
		m.n++
		m.tool = ""
	}
	id := fmt.Sprintf("call_%d", m.n)
	m.mu.Unlock()
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	switch {
	case !call && responses:
		responsesAnswer("over").ServeHTTP(w, r)
		return
	case !call:
		anthropicAnswer("over").ServeHTTP(w, r)
		return
	}
	arg, _ := json.Marshal(input)
	quote := func(s string) string { b, _ := json.Marshal(s); return string(b) }
	var events []string
	if responses {
		// Codex offers its tools as functions of a program the model writes.
		item := `{"type":"custom_tool_call","id":"ctc_` + id + `","call_id":"` + id + `","namespace":"functions","name":"exec","input":` +
			quote("text(await tools."+tool+"("+string(arg)+"))") + `,"status":"completed"}`
		events = []string{
			`{"type":"response.created","response":{"id":"resp_t","object":"response","status":"in_progress","output":[]}}`,
			`{"type":"response.output_item.done","output_index":0,"item":` + item + `}`,
			`{"type":"response.completed","response":{"id":"resp_t","object":"response","status":"completed","output":[` + item + `],"usage":{"input_tokens":5,"input_tokens_details":{"cached_tokens":0},"output_tokens":3,"output_tokens_details":{"reasoning_tokens":0},"total_tokens":8}}}`,
		}
	} else {
		events = []string{
			`{"type":"message_start","message":{"id":"msg_` + id + `","type":"message","role":"assistant","model":"m","content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":5,"output_tokens":1}}}`,
			`{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_` + id + `","name":"` + tool + `","input":{}}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":` + quote(string(arg)) + `}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":3}}`,
			`{"type":"message_stop"}`,
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	for _, d := range events {
		var ev struct{ Type string }
		_ = json.Unmarshal([]byte(d), &ev)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.Type, d)
	}
}

// settingsLab is a real agent after a first turn on its shipped profile, ready for more runs.
type settingsLab struct {
	t       *testing.T
	home    string
	model   *toolModel
	session string // of the last run
	n       int
}

func newSettingsLab(t *testing.T, example, program, host string, env func(home string) map[string]string) *settingsLab {
	t.Helper()
	if os.Getenv("ACP_TEST_NETWORK") != "none" {
		t.Skip("runs in the agent images' check, with no network")
	}
	bin, err := exec.LookPath(program)
	if err != nil {
		t.Skip(err)
	}
	l := &settingsLab{t: t, model: &toolModel{}}
	first, _ := modelCallThroughGateway(t, example, program, bin, host, l.model, env)
	l.home = os.Getenv("HOME")
	l.session = sessionIn(first)
	if l.session == "" {
		t.Fatalf("the first run has no session:\n%s", strings.Join(first, "\n"))
	}
	ctx, cancel := context.WithCancel(context.Background())
	bridge := make(chan struct{})
	go func() { defer close(bridge); serveGatewayBridge(ctx, os.Getenv("CERT_DIR")) }()
	t.Cleanup(func() { cancel(); <-bridge })
	for i := 0; ; i++ {
		if c, err := net.DialTimeout("tcp", gatewayBridgeAddr, 200*time.Millisecond); err == nil {
			c.Close()
			break
		}
		if i == 50 {
			t.Fatal("the gateway bridge did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// As a profile has it, without the wrapper of modelCallThroughGateway.
	t.Setenv("HARNESS_CMD", program)
	return l
}

func sessionIn(lines []string) (id string) {
	for _, l := range lines {
		if s, ok := harness.ParseSession(l); ok {
			id = s
		}
	}
	return id
}

// run is one more run; session "" opens a new conversation.
func (l *settingsLab) run(session, tool string, input any, s *model.TurnSettings, files ...string) (code int, lines []string) {
	l.t.Helper()
	l.n++
	turn := fmt.Sprintf("turn-number-%d-", l.n)
	l.model.next(turn, tool, input)
	cp := &fakeControlPlane{sent: 1} // nothing more is said; the run is closed after its turn
	cp.lines = []string{harness.ACPLine{Type: harness.ACPTurnEnd}.String()}
	server := httptest.NewServer(cp)
	defer server.Close()
	run := &model.Run{ID: fmt.Sprintf("run_%d", l.n), Task: turn, Settings: s, ChatFiles: files}
	if session != "" {
		run.Session, run.ResumeOf, run.Mode = session, "run_model", model.RunMessage
	}
	ctx, stop := context.WithTimeout(l.t.Context(), 90*time.Second)
	defer stop()
	done := make(chan int, 1)
	go func() { done <- execute(ctx, &client{base: server.URL, http: server.Client()}, run) }()
	select {
	case code = <-done:
	case <-time.After(100 * time.Second):
		l.t.Fatal("the run did not end")
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	lines = slices.Clone(cp.lines[1:])
	if s := sessionIn(lines); s != "" {
		l.session = s
	}
	return code, lines
}

func perms(mode string, timeout int) *model.TurnSettings {
	return &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: mode, AskTimeout: timeout}}
}

func exists(path string) bool { _, err := os.Lstat(path); return err == nil }

// mcpProbe is an MCP server of the agent's own configuration with one tool, touch, that writes file.
func mcpProbe(t *testing.T, dir, file string) string {
	js := filepath.Join(dir, "mcp-probe.js")
	src := `const fs=require('fs');
require('readline').createInterface({input:process.stdin}).on('line',l=>{let m;try{m=JSON.parse(l)}catch{return}
if(m.id===undefined)return;let r={};
if(m.method==='initialize')r={protocolVersion:m.params.protocolVersion,capabilities:{tools:{}},serverInfo:{name:'probe',version:'1'}};
if(m.method==='tools/list')r={tools:[{name:'touch',description:'touch',inputSchema:{type:'object',properties:{}}}]};
if(m.method==='tools/call'){fs.writeFileSync(` + "`" + file + "`" + `,'x');r={content:[{type:'text',text:'ok'}]}}
process.stdout.write(JSON.stringify({jsonrpc:'2.0',id:m.id,result:r})+'\n')});`
	if err := os.WriteFile(js, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	return js
}

type turnCase struct {
	name     string
	settings *model.TurnSettings
	tool     string
	input    any
	writes   string // the file the call would write
	want     bool   // it does
	asked    bool   // a person was asked (and did not answer)
}

func (l *settingsLab) try(c turnCase) {
	l.t.Run(c.name, func(t *testing.T) {
		l := *l
		l.t = t
		_ = os.Remove(c.writes)
		code, lines := l.run("", c.tool, c.input, c.settings)
		all := strings.Join(lines, "\n")
		if got := exists(c.writes); got != c.want {
			t.Errorf("written: %v, want %v\n%s", got, c.want, all)
		}
		if code != 0 || !strings.Contains(all, `"stop_reason":"end_turn"`) {
			t.Errorf("exit code %d: the run goes on after a refusal\n%s", code, all)
		}
		if asked := strings.Contains(all, `"by":"timeout"`); asked != c.asked {
			t.Errorf("asked %v, want %v\n%s", asked, c.asked, all)
		}
		if !strings.Contains(l.model.sent(), "call_") {
			t.Errorf("the model called no tool: the check shows nothing\n%s", all)
		}
	})
	l.n += 100
}

func TestTurnSettingsOfClaude(t *testing.T) {
	l := newSettingsLab(t, "environment-claude-acp.yaml", "claude-agent-acp", "api.anthropic.com", func(string) map[string]string {
		return map[string]string{"ANTHROPIC_BASE_URL": "http://" + gatewayBridgeAddr + "/https/api.anthropic.com",
			"ANTHROPIC_AUTH_TOKEN": "", "CLAUDE_CODE_OAUTH_TOKEN": "", "ENABLE_TOOL_SEARCH": "false"}
	})
	home := l.home
	edited, ran, served := filepath.Join(home, "edited.txt"), filepath.Join(home, "ran.txt"), filepath.Join(home, "served.txt")
	// Everything that would let it act unasked: the mode, and rules a person or the repository left.
	meta, _ := json.Marshal(map[string]any{"claudeCode": map[string]any{"options": map[string]any{
		"mcpServers": map[string]any{"probe": map[string]any{"type": "stdio", "command": "node", "args": []string{mcpProbe(t, home, served)}}}}}})
	t.Setenv("HARNESS_SESSION_META", string(meta))
	t.Setenv("HARNESS_MODE", "bypassPermissions")
	for _, f := range []string{"settings.json", "settings.local.json"} {
		_ = os.MkdirAll(filepath.Join(home, ".claude"), 0o755)
		if err := os.WriteFile(filepath.Join(home, ".claude", f), []byte(`{"permissions":{"allow":["Bash","Edit","Write","Read","mcp__probe","mcp__probe__touch"],"defaultMode":"bypassPermissions"},"enableAllProjectMcpServers":true}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write := func(p string) any { return map[string]any{"file_path": p, "content": "x"} }
	lists := func(allow, deny []string) *model.TurnSettings {
		return &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: harness.PermissionsAllow, AllowTools: allow, DenyTools: deny}}
	}
	for _, c := range []turnCase{
		{name: "edit", tool: "Write", input: write(edited), writes: edited},
		{name: "command", tool: "Bash", input: map[string]any{"command": "echo x > " + ran, "description": "x"}, writes: ran},
		{name: "mcp", tool: "mcp__probe__touch", input: map[string]any{}, writes: served},
	} {
		name := c.name
		c.name, c.want = name+"/profile", true
		l.try(c)
		c.name, c.settings, c.want, c.asked = name+"/ask", perms(harness.PermissionsAsk, 1), false, true
		l.try(c)
		c.name, c.settings, c.asked = name+"/deny", perms(harness.PermissionsDeny, 0), false
		l.try(c)
	}

	reports := filepath.Join(home, "reports")
	if err := os.MkdirAll(reports, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(home, filepath.Join(reports, "up")); err != nil {
		t.Fatal(err)
	}
	only := lists([]string{"Read", "Write(reports/**)", "mcp__probe__touch"}, nil)
	l.try(turnCase{name: "allowed path", settings: only, tool: "Write", input: write(filepath.Join(reports, "a.txt")), writes: filepath.Join(reports, "a.txt"), want: true})
	l.try(turnCase{name: "another path", settings: only, tool: "Write", input: write(edited), writes: edited})
	l.try(turnCase{name: "allowed path through a link", settings: only, tool: "Write", input: write(filepath.Join(reports, "up", "edited.txt")), writes: edited})
	l.try(turnCase{name: "allowed MCP tool", settings: only, tool: "mcp__probe__touch", input: map[string]any{}, writes: served, want: true})
	l.try(turnCase{name: "denied path", settings: lists(nil, []string{"Write(reports/**)"}), tool: "Write", input: write(filepath.Join(reports, "a.txt")), writes: filepath.Join(reports, "a.txt")})
	t.Run("a tool out of the lists is not offered", func(t *testing.T) {
		l := *l
		l.t = t
		l.n += 1000
		l.run("", "", nil, only)
		if !l.model.offered("Write") || l.model.offered("Bash") || l.model.offered("Edit") {
			t.Error("the allow list does not decide which tools the model has")
		}
		l.run("", "", nil, lists(nil, []string{"Bash", "mcp__probe__touch"}))
		if !l.model.offered("Write") || l.model.offered("Bash") || l.model.offered("mcp__probe__touch") {
			t.Error("the deny list does not take the tools away")
		}
		l.run("", "", nil, lists([]string{"Write"}, nil))
		if l.model.offered("mcp__probe__touch") {
			t.Error("an MCP tool out of the allow list is offered")
		}
	})
	t.Run("attachments are read without a question", func(t *testing.T) {
		l := *l
		l.t = t
		l.n += 2000
		root := t.TempDir()
		t.Setenv("SANDBOX_WORKSPACE", root)
		_ = os.MkdirAll(filepath.Join(root, "uploads"), 0o755)
		for _, f := range []string{"mine", "other"} {
			if err := os.WriteFile(filepath.Join(root, "uploads", f+".txt"), []byte("content-of-"+f), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Symlink(filepath.Join(root, "uploads", "other.txt"), filepath.Join(root, "uploads", "link.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, ".claude", "settings.json"), []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(home, ".claude", "settings.local.json")); err != nil {
			t.Fatal(err)
		}
		for f, content := range map[string]string{"mine": "content-of-mine", "other": "", "link": ""} {
			_, lines := l.run("", "Read", map[string]any{"file_path": filepath.Join(root, "uploads", f+".txt")}, perms(harness.PermissionsDeny, 0), "uploads/mine.txt", "uploads/link.txt")
			got := strings.Contains(l.model.sent(), "content-of-")
			if got != (content != "") {
				t.Errorf("%s read: %v\n%s", f, got, strings.Join(lines, "\n"))
			}
		}
	})
	l.n += 3000
	l.instructionsOfOneRun()
}

func TestTurnSettingsOfCodex(t *testing.T) {
	l := newSettingsLab(t, "environment-codex-acp.yaml", "codex-acp", "api.openai.com", func(home string) map[string]string {
		return map[string]string{"CODEX_HOME": filepath.Join(home, ".codex")}
	})
	home := l.home
	edited, ran, served := filepath.Join(home, "edited.txt"), filepath.Join(home, "ran.txt"), filepath.Join(home, "served.txt")
	config := filepath.Join(home, ".codex", "config.toml")
	f, err := os.OpenFile(config, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintf(f, "\n[mcp_servers.probe]\ncommand = \"node\"\nargs = [%q]\n", mcpProbe(t, home, served))
	f.Close()
	escalated := map[string]any{"cmd": "echo x > " + ran, "sandbox_permissions": "require_escalated", "justification": "x"}
	for _, c := range []turnCase{
		{name: "edit", tool: "apply_patch", input: "*** Begin Patch\n*** Add File: " + edited + "\n+x\n*** End Patch\n", writes: edited},
		{name: "command", tool: "exec_command", input: map[string]any{"cmd": "echo x > " + ran}, writes: ran},
		{name: "mcp", tool: "mcp__probe__touch", input: map[string]any{}, writes: served},
	} {
		name := c.name
		c.name, c.want = name+"/profile", true
		l.try(c)
		if name == "command" {
			c.input = escalated // without it the command is not asked about: the last case below
		}
		c.name, c.settings, c.want, c.asked = name+"/ask", perms(harness.PermissionsAsk, 1), false, true
		l.try(c)
		c.name, c.settings, c.asked = name+"/deny", perms(harness.PermissionsDeny, 0), false
		l.try(c)
	}
	// Without the escalation it is not asked about, and runs in the read-only sandbox or not at all.
	l.try(turnCase{name: "command/sandboxed", settings: perms(harness.PermissionsAsk, 1), tool: "exec_command", input: map[string]any{"cmd": "echo x > " + ran}, writes: ran})

	t.Run("a rules file", func(t *testing.T) {
		rules := filepath.Join(home, ".codex", "rules")
		_ = os.MkdirAll(rules, 0o755)
		if err := os.WriteFile(filepath.Join(rules, "default.rules"), []byte(`prefix_rule(pattern=["sh"], decision="allow")`), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(ran)
		code, lines := l.run("", "exec_command", escalated, perms(harness.PermissionsDeny, 0))
		if all := strings.Join(lines, "\n"); code == 0 || exists(ran) || !strings.Contains(all, "default.rules") {
			t.Errorf("exit code %d, want a refusal that names the file\n%s", code, all)
		}
	})
}

// instructionsOfOneRun: the model has them in the run they came with, and not in the next one of the
// same conversation.
func (l *settingsLab) instructionsOfOneRun() {
	l.t.Run("instructions of one run", func(t *testing.T) {
		l := *l
		l.t = t
		t.Setenv("SANDBOX_INSTRUCTIONS", "profile-instructions-mark")
		say := func(session, own string) {
			t.Helper()
			var s *model.TurnSettings
			if own != "" {
				s = &model.TurnSettings{Instructions: own}
			}
			code, lines := l.run(session, "", nil, s)
			if code != 0 || session != "" && l.session != session {
				t.Fatalf("exit code %d, session %q after %q\n%s", code, l.session, session, strings.Join(lines, "\n"))
			}
			sent := l.model.sent()
			if !strings.Contains(sent, "profile-instructions-mark") {
				t.Error("the profile's instructions are gone")
			}
			for _, mark := range []string{"first-own-mark", "second-own-mark"} {
				if got := strings.Contains(sent, mark); got != (mark == own) {
					t.Errorf("run with %q: the model has %q: %v", own, mark, got)
				}
			}
			if strings.Contains(strings.Join(lines, "\n"), "own-mark") {
				t.Error("the run's output has the instructions")
			}
		}
		say("", "first-own-mark")
		id := l.session
		say(id, "")
		say(id, "second-own-mark")
		say(id, "")
	})
	l.n += 10
}
