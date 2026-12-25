package main

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/k1dory/acpx"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// settled is a client for a run with the settings, as executeACP makes it, and an agent of that name
// that offers the modes.
func settled(t *testing.T, s *model.TurnSettings, command string, modes ...string) (*acpClient, *coreConn, *model.Run) {
	t.Helper()
	clearACPEnv(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CODEX_HOME", "")
	t.Setenv("PWD", t.TempDir())
	t.Setenv("SANDBOX_REPO_DIR", "/nonexistent")
	run := &model.Run{Task: "go", Settings: s}
	cl := &acpClient{permissions: harness.PermissionsAllow, askTimeout: time.Minute, systemPrompt: func() bool { return true }}
	if err := cl.settingsOf(run, command); err != nil {
		t.Fatal(err)
	}
	conn := &coreConn{init: acp.InitializeResponse{AgentInfo: &acp.Implementation{Name: "@agentclientprotocol/" + command}}}
	if len(modes) > 0 {
		conn.newRes.ConfigOptions = []acp.SessionConfigOption{selectOption("mode", acp.SessionConfigOptionCategoryMode, modes[0], modes...)}
		if want := cl.gate; want != nil {
			conn.configAfter = []acp.SessionConfigOption{selectOption("mode", acp.SessionConfigOptionCategoryMode, want.mode(), modes...)}
		}
	}
	return cl, conn, run
}

func TestARunWithPermissionsStartsInAModeThatAsks(t *testing.T) {
	deny := perms(harness.PermissionsDeny, 0)
	for _, c := range []struct {
		name, command string
		modes         []string // the first is the one the session opens in
		stays         bool     // the agent does not change it
		runs          bool
	}{
		{"claude", "claude-agent-acp", []string{"bypassPermissions", "default"}, false, true},
		{"codex", "codex-acp", []string{"agent-full-access", "read-only"}, false, true},
		{"already", "claude-agent-acp", []string{"default"}, false, true},
		{"not offered", "claude-agent-acp", []string{"bypassPermissions"}, false, false},
		{"the agent stays where it is", "claude-agent-acp", []string{"bypassPermissions", "default"}, true, false},
		{"no modes at all", "claude-agent-acp", nil, false, false},
	} {
		cl, conn, run := settled(t, deny, c.command, c.modes...)
		if c.stays {
			conn.configAfter = conn.newRes.ConfigOptions
		} else if !c.runs && len(c.modes) > 0 {
			conn.configAfter = nil
		}
		code, lines := runCore(t, conn, cl, run)
		all := strings.Join(lines, "\n")
		if c.runs != (code == 0) || c.runs != (len(conn.prompts) == 1) || c.runs == strings.Contains(all, "unprocessed") {
			t.Errorf("%s: exit %d, prompts %q\n%s", c.name, code, conn.prompts, all)
		}
	}
	// Another agent behind the same command.
	cl, conn, run := settled(t, deny, "claude-agent-acp", "default")
	conn.init.AgentInfo.Name = "other"
	if code, _ := runCore(t, conn, cl, run); code == 0 || len(conn.prompts) != 0 {
		t.Error("an unknown agent got the message")
	}
}

func TestClaudeIsToldToAskWhateverItsSettingsSay(t *testing.T) {
	cl, conn, run := settled(t, &model.TurnSettings{Instructions: "own-mark", Permissions: &model.TurnPermissions{Mode: "allow",
		AllowTools: []string{"Read", "Edit(a/**)", "Edit(b)", "Bash"}, DenyTools: []string{"Bash", "Edit(a/x)"}}}, "claude-agent-acp", "default")
	t.Setenv("SANDBOX_INSTRUCTIONS", "profile-mark")
	t.Setenv("HARNESS_SESSION_META", `{"claudeCode":{"options":{"maxTurns":3,"disallowedTools":["WebFetch"],"settings":{"permissions":{"ask":["Read"]}}}}}`)
	if code, lines := runCore(t, conn, cl, run); code != 0 || strings.Contains(strings.Join(lines, "\n"), "mark") {
		t.Fatalf("exit %d\n%s", code, lines)
	}
	want := map[string]any{
		"systemPrompt": map[string]any{"append": "profile-mark\n\nown-mark", "snapshot": false},
		"claudeCode": map[string]any{"options": map[string]any{
			"maxTurns":        3.0,
			"tools":           []any{"Read", "Edit", "Bash"},
			"disallowedTools": []any{"WebFetch", "Bash", "mcp__*"},
			"settings": map[string]any{"permissions": map[string]any{
				"ask": []any{"Read", "Bash", "PowerShell", "Monitor", "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch", "Workflow", "mcp__*"}}},
		}}}
	if !reflect.DeepEqual(conn.newReq.Meta, want) {
		t.Fatalf("meta %v\nwant %v", conn.newReq.Meta, want)
	}
	if strings.Contains(strings.Join(conn.prompts, "\n"), "mark") {
		t.Fatalf("instructions in the prompt: %q", conn.prompts)
	}
	// A run without settings is as it was.
	cl, conn, run = settled(t, nil, "claude-agent-acp", "bypassPermissions")
	t.Setenv("HARNESS_SESSION_META", "")
	if code, _ := runCore(t, conn, cl, run); code != 0 || len(conn.newReq.Meta) != 0 {
		t.Fatalf("without settings: %v", conn.newReq.Meta)
	}
}

func TestInstructionsGoToClaudeOnly(t *testing.T) {
	cl, conn, run := settled(t, &model.TurnSettings{Instructions: "own-mark"}, "codex-acp", "agent")
	if code, lines := runCore(t, conn, cl, run); code == 0 || len(conn.prompts) != 0 || !strings.Contains(strings.Join(lines, "\n"), "unprocessed") || strings.Contains(strings.Join(lines, "\n"), "own-mark") {
		t.Fatalf("exit %d, prompts %q\n%s", code, conn.prompts, lines)
	}
	own := &model.Run{Settings: &model.TurnSettings{Instructions: "x"}}
	t.Setenv("SANDBOX_INSTRUCTIONS", "")
	for c, takes := range map[string]bool{
		`claude -p "$SANDBOX_TASK"`:        true,
		`my-agent "$SANDBOX_TASK"`:         false,
		`my-agent "$SANDBOX_INSTRUCTIONS"`: false,
		`claude -p x --system-prompt y`:    false,
	} {
		got, why := textSettings(withInstructions(c), own)
		if takes != (why == "") || takes != strings.Contains(got, "--system-prompt-snapshot off") || takes != strings.Contains(got, `--append-system-prompt "$SANDBOX_INSTRUCTIONS"`) {
			t.Errorf("%s: %q %q", c, got, why)
		}
	}
	if _, why := textSettings(`claude -p x "$SANDBOX_INSTRUCTIONS"`, &model.Run{Settings: perms("deny", 0)}); why == "" {
		t.Error("permissions for a harness that asks nothing")
	}
}

// askToUse is Claude's request to use the tool on the file.
func askToUse(id, tool, file string) acp.RequestPermissionRequest {
	r := editRequest()
	r.ToolCall = acp.ToolCallUpdate{ToolCallId: acp.ToolCallId(id), RawInput: map[string]any{"file_path": file}}
	if tool != "" {
		r.ToolCall.Meta = map[string]any{"claudeCode": map[string]any{"toolName": tool}}
	}
	r.Options = append([]acp.PermissionOption{{OptionId: "always", Name: "Always", Kind: acp.PermissionOptionKindAllowAlways}}, r.Options...)
	return r
}

func answer(t *testing.T, cl *acpClient, r acp.RequestPermissionRequest) string {
	t.Helper()
	resp, err := cl.RequestPermission(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Outcome.Selected == nil {
		return "cancelled"
	}
	return string(resp.Outcome.Selected.OptionId)
}

func TestToolListsDecideByTheFileItself(t *testing.T) {
	cl, _, _ := settled(t, &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: "allow",
		AllowTools: []string{"Edit(out/**)", "Write", "Read"}, DenyTools: []string{"Write(secret/**)", "Read"}}}, "claude-agent-acp", "default")
	cl.emit = func(string) {}
	dir := harnessDir()
	for _, d := range []string{"out", "secret", "else"} {
		if err := os.Mkdir(filepath.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for link, to := range map[string]string{"out/up": "../else", "alias": "secret", "out/dangling": "../else/none", "out/in": "."} {
		if err := os.Symlink(to, filepath.Join(dir, link)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		tool, file string
		want       bool
	}{
		{"Edit", "out/a", true}, {"Edit", "out/new/dir/a", true}, {"Edit", "out/in/a", true}, {"Edit", "else/a", false}, {"Edit", "out/up/a", false}, {"Edit", "out/dangling", false},
		{"Edit", "out/../else/a", false}, {"Edit", "/etc/passwd", false}, {"Edit", "", false},
		{"Write", "else/a", true}, {"Write", "secret/a", false}, {"Write", "alias/a", false}, {"Write", "secret/new/a", false}, {"Write", "/tmp/a", false},
		{"Read", "else/a", false}, {"Bash", "", false}, {"mcp__a__b", "", false},
	} {
		file := c.file
		if file != "" && !filepath.IsAbs(file) {
			file = dir + "/" + file
		}
		if got := answer(t, cl, askToUse("1", c.tool, file)); got != map[bool]string{true: "yes", false: "no"}[c.want] {
			t.Errorf("%s %s: %s", c.tool, c.file, got)
		}
	}
}

// Claude's request names no tool of its own: the tool call before it does, and may be handled later.
func TestAToolIsKnownByItsCall(t *testing.T) {
	old := toolNameWait
	t.Cleanup(func() { toolNameWait = old })
	toolNameWait = 50 * time.Millisecond
	cl, _, _ := settled(t, &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: "allow", DenyTools: []string{"Bash"}}}, "claude-agent-acp", "default")
	cl.emit = func(string) {}
	if got := answer(t, cl, askToUse("unknown", "", "")); got != "no" {
		t.Fatalf("an unknown tool: %s", got)
	}
	toolNameWait = 10 * time.Second
	for tool, want := range map[string]string{"Bash": "no", "Write": "yes"} {
		done := make(chan string, 1)
		go func() { done <- answer(t, cl, askToUse(tool, "", harnessDir()+"/a")) }()
		time.Sleep(20 * time.Millisecond)
		start := acp.StartToolCall(acp.ToolCallId(tool), "x")
		start.ToolCall.Meta = map[string]any{"claudeCode": map[string]any{"toolName": tool}}
		if err := cl.SessionUpdate(t.Context(), acp.SessionNotification{SessionId: "s", Update: start}); err != nil {
			t.Fatal(err)
		}
		if got := <-done; got != want {
			t.Errorf("%s: %s, want %s", tool, got, want)
		}
	}
}

func TestAttachmentsAreReadWithoutAQuestion(t *testing.T) {
	root := t.TempDir()
	for _, f := range []string{"mine.txt", "other.txt"} {
		_ = os.MkdirAll(filepath.Join(root, "uploads"), 0o755)
		if err := os.WriteFile(filepath.Join(root, "uploads", f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("other.txt", filepath.Join(root, "uploads", "link.txt")); err != nil {
		t.Fatal(err)
	}
	for name, s := range map[string]*model.TurnSettings{"message": perms("deny", 0), "profile": nil} {
		cl, _, _ := settled(t, s, "claude-agent-acp", "default")
		t.Setenv("SANDBOX_WORKSPACE", root)
		cl.emit, cl.permissions = func(string) {}, "deny"
		cl.noteFiles([]string{"uploads/mine.txt", "uploads/link.txt", "uploads/gone.txt"})
		for _, c := range []struct{ tool, file, want string }{
			{"Read", "uploads/mine.txt", "yes"}, {"Read", "uploads/other.txt", "no"}, {"Read", "uploads/link.txt", "no"}, {"Read", "uploads/gone.txt", "no"},
			{"Read", "uploads", "no"}, {"Read", "uploads/../uploads/mine.txt", "no"}, {"Write", "uploads/mine.txt", "no"},
		} {
			if got := answer(t, cl, askToUse("1", c.tool, root+"/"+c.file)); got != c.want {
				t.Errorf("%s: %s %s: %s", name, c.tool, c.file, got)
			}
		}
	}
	// A deny list goes before it.
	cl, _, _ := settled(t, &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: "ask", DenyTools: []string{"Read"}}}, "claude-agent-acp", "default")
	t.Setenv("SANDBOX_WORKSPACE", root)
	cl.emit = func(string) {}
	cl.noteFiles([]string{"uploads/mine.txt"})
	if got := answer(t, cl, askToUse("1", "Read", root+"/uploads/mine.txt")); got != "no" {
		t.Errorf("a denied Read: %s", got)
	}
}

// With ask of a message a person is asked about every action, and no answer is a refusal of that one.
func TestAskOfAMessage(t *testing.T) {
	ask, lines := askClient(time.Minute)
	cl, _, _ := settled(t, &model.TurnSettings{Permissions: &model.TurnPermissions{Mode: "ask", AskTimeout: 1}}, "claude-agent-acp", "default")
	cl.emit, cl.pending = ask.emit, ask.pending
	if cl.askTimeout != time.Second || cl.permissions != "ask" {
		t.Fatalf("%s %s", cl.askTimeout, cl.permissions)
	}
	cl.askTimeout = 30 * time.Millisecond
	if got := answer(t, cl, askToUse("1", "Write", "/a")); got != "no" {
		t.Fatalf("no answer: %s", got)
	}
	if req := waitRequest(t, lines); slices.ContainsFunc(req.Request.Options, func(o acpx.Option) bool { return o.Kind == "allow_always" }) || len(req.Request.Options) != 2 {
		t.Fatalf("options %+v", req.Request.Options)
	}
	if why := cl.takeStopped(); why != stoppedByTimeout || cl.takeStopped() != "" {
		t.Fatalf("stopped %q", why)
	}
}

// An agent that ends its turn on a refusal nobody gave is told to go on, a bounded number of times
// and not ahead of a message that waits.
func TestTheTurnGoesOnAfterARefusalByTheSettings(t *testing.T) {
	stubborn := func(cl *acpClient, times int) func(int, string) (acp.PromptResponse, error) {
		return func(n int, _ string) (acp.PromptResponse, error) {
			if n >= times {
				return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
			}
			_, err := cl.RequestPermission(context.Background(), editRequest())
			return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, err
		}
	}
	for _, c := range []struct {
		times, prompts int
		messages       []string
	}{{1, 2, nil}, {3, 4, nil}, {100, 1 + maxGoOn, nil}, {1, 2, []string{"next"}}} {
		cl, conn, run := settled(t, perms("deny", 0), "codex-acp", "agent-full-access", "read-only")
		conn.prompt = stubborn(cl, c.times)
		code, lines := runCore(t, conn, cl, run, c.messages...)
		if code != 0 || len(conn.prompts) != c.prompts {
			t.Errorf("%d refusals: exit %d, prompts %q\n%s", c.times, code, conn.prompts, strings.Join(lines, "\n"))
			continue
		}
		if len(c.messages) == 0 && conn.prompts[1] != stoppedBySettings+goOn || len(c.messages) > 0 && conn.prompts[1] != "next" {
			t.Errorf("then %q", conn.prompts[1])
		}
	}
	// The profile's own deny is as it was.
	cl, conn, run := settled(t, nil, "codex-acp", "agent")
	cl.permissions = "deny"
	conn.prompt = stubborn(cl, 1)
	if code, _ := runCore(t, conn, cl, run); code != 0 || len(conn.prompts) != 1 {
		t.Errorf("without settings: exit %d, prompts %q", code, conn.prompts)
	}
}

// Another mode in the middle of the run, where nothing would be asked, ends it.
func TestLeavingTheModeEndsTheRun(t *testing.T) {
	for name, update := range map[string]acp.SessionUpdate{
		"mode":   {CurrentModeUpdate: &acp.SessionCurrentModeUpdate{CurrentModeId: "bypassPermissions"}},
		"option": {ConfigOptionUpdate: &acp.SessionConfigOptionUpdate{ConfigOptions: []acp.SessionConfigOption{selectOption("mode", acp.SessionConfigOptionCategoryMode, "bypassPermissions", "default", "bypassPermissions")}}},
	} {
		cl, conn, run := settled(t, perms("deny", 0), "claude-agent-acp", "default", "bypassPermissions")
		aborted := 0
		cl.abort = func() { aborted++ }
		conn.prompt = func(int, string) (acp.PromptResponse, error) {
			same := acp.SessionUpdate{CurrentModeUpdate: &acp.SessionCurrentModeUpdate{CurrentModeId: "default"}}
			for _, u := range []acp.SessionUpdate{same, update, update} {
				_ = cl.SessionUpdate(context.Background(), acp.SessionNotification{Update: u})
				if reflect.DeepEqual(u, same) && aborted != 0 {
					t.Errorf("%s: aborted in the same mode", name)
				}
			}
			return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
		}
		if runCore(t, conn, cl, run); aborted != 1 {
			t.Errorf("%s: aborted %d times", name, aborted)
		}
	}
}

func TestCodexRulesFilesAreFound(t *testing.T) {
	home, repo := t.TempDir(), t.TempDir()
	dir := filepath.Join(repo, "a", "b")
	t.Setenv("CODEX_HOME", "")
	put := func(path string) string {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	put(filepath.Join(home, ".codex", "rules", "README.md"))
	put(filepath.Join(dir, "x"))
	if f := codexRules(home, dir); f != "" {
		t.Fatalf("found %s", f)
	}
	for _, path := range []string{filepath.Join(home, ".codex", "rules", "default.rules"), filepath.Join(repo, ".codex", "rules", "a.rules"), filepath.Join(dir, ".codex", "rules", "b.rules")} {
		put(path)
		if f := codexRules(home, dir); f != path {
			t.Errorf("found %q, want %s", f, path)
		}
		if _, err := newTurnGate(&model.TurnPermissions{Mode: "deny"}, "codex-acp", dir); path != filepath.Join(home, ".codex", "rules", "default.rules") && err == nil {
			t.Errorf("a gate with %s", path)
		}
		_ = os.Remove(path)
	}
	other := t.TempDir()
	t.Setenv("CODEX_HOME", other)
	if path := put(filepath.Join(other, "rules", "c.rules")); codexRules(home, dir) != path {
		t.Error("CODEX_HOME is not looked at")
	}
}
