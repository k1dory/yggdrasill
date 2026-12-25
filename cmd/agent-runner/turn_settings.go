package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"github.com/k1dory/acpx"
)

// What one message adds to the profile (model.TurnSettings) holds for its whole run: the agent's
// session is opened with it. A run that cannot be held to its settings is not run.

// runInstructions are the profile's instructions and the run's after them. They are never logged.
func runInstructions(run *model.Run) string {
	profile := os.Getenv("SANDBOX_INSTRUCTIONS")
	if run.Settings == nil || run.Settings.Instructions == "" {
		return profile
	}
	if strings.TrimSpace(profile) == "" {
		return run.Settings.Instructions
	}
	return strings.TrimSpace(profile) + "\n\n" + run.Settings.Instructions
}

func ownInstructions(run *model.Run) bool {
	return run.Settings != nil && run.Settings.Instructions != ""
}

// notRun tells the conversation why the run's message is not processed.
func notRun(why string) string {
	return harness.Undelivered(harness.Unprocessed, "The message was not processed: "+why, nil).String()
}

// turnGate holds the agent to the run's permissions: started and configured so that it asks before
// it edits, runs a command or calls an MCP server's tool, and answered here.
type turnGate struct {
	agent       string // harness.AgentClaude or AgentCodex
	dir         string // the agent's directory
	allow, deny []harness.ToolRule
	armed       bool // the session is in mode(): another one ends the run (acpClient.mu)
}

// newTurnGate is nil without permissions of the run's own.
func newTurnGate(p *model.TurnPermissions, command, dir string) (*turnGate, error) {
	if p == nil {
		return nil, nil
	}
	g := &turnGate{agent: harness.PermissionAgent(command), dir: dir}
	if g.agent == "" {
		return nil, errors.New("the sandbox's harness cannot be held to the permissions it asks for")
	}
	for _, l := range []struct {
		in  []string
		out *[]harness.ToolRule
	}{{p.AllowTools, &g.allow}, {p.DenyTools, &g.deny}} {
		for _, s := range l.in {
			r, ok := harness.ParseToolRule(s)
			if !ok || g.agent != harness.AgentClaude {
				return nil, errors.New("the sandbox's runner does not know a tool rule it has")
			}
			*l.out = append(*l.out, r)
		}
	}
	if g.agent == harness.AgentCodex {
		if f := codexRules(os.Getenv("HOME"), dir); f != "" {
			return nil, fmt.Errorf("Codex would run what the rules in %s allow without asking; delete the file to use permissions of a message", f)
		}
	}
	return g, nil
}

// codexRules is a file of command rules Codex would load for a session in dir ("": none). It takes
// them from its home and, as the adapter trusts the directory, from .codex of dir and those above.
func codexRules(home, dir string) string {
	base := os.Getenv("CODEX_HOME")
	if base == "" {
		base = filepath.Join(home, ".codex")
	}
	dirs := []string{"/etc/codex", base}
	for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
		dirs = append(dirs, filepath.Join(d, ".codex"))
		if d == filepath.Dir(d) {
			break
		}
	}
	for _, d := range dirs {
		rules := filepath.Join(d, "rules")
		entries, err := os.ReadDir(rules)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return rules // cannot tell
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".rules") {
				return filepath.Join(rules, e.Name())
			}
		}
	}
	return ""
}

// mode is the agent's own mode in which it asks: Claude's permission checks on; Codex without the
// right to write, so an edit needs an approval, and a command either has one or runs in its
// read-only sandbox (which does not start in a pod: the command then fails).
func (g *turnGate) mode() string {
	if g.agent == harness.AgentClaude {
		return "default"
	}
	return "read-only"
}

// claudeAsks are the tools Claude asks about whatever a settings file allows: an ask rule goes
// before any allow rule. They write files, run commands, reach out of the pod or start work that does.
var claudeAsks = []string{"Bash", "PowerShell", "Monitor", "Edit", "Write", "NotebookEdit", "WebFetch", "WebSearch", "Workflow", "mcp__*"}

// claudeMeta is the profile's _meta with Claude's options for a run with settings: its system prompt
// and tools are this run's own (Claude records those of a session's first request, and sends them
// again whatever a later run says), and with a gate g it asks as the gate needs.
func claudeMeta(profile map[string]any, instructions string, g *turnGate) (map[string]any, error) {
	// A copy by JSON: the maps inside are changed.
	meta := map[string]any{}
	if b, err := json.Marshal(profile); err != nil {
		return nil, err
	} else if err := json.Unmarshal(b, &meta); err != nil {
		return nil, err
	}
	if meta == nil {
		meta = map[string]any{}
	}
	object := func(in map[string]any, key string) (map[string]any, error) {
		if in[key] == nil {
			in[key] = map[string]any{}
		}
		o, ok := in[key].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("the profile's session_meta has a %s that permissions cannot be added to", key)
		}
		return o, nil
	}
	prompt, preset := meta["systemPrompt"].(map[string]any)
	if instructions != "" || meta["systemPrompt"] == nil {
		if !preset {
			prompt = map[string]any{}
		}
		if instructions != "" {
			prompt["append"] = instructions
		}
		meta["systemPrompt"], preset = prompt, true
	}
	if preset { // a text is the profile's own whole prompt, the same in every run
		prompt["snapshot"] = false
	}
	if g == nil {
		return meta, nil
	}
	claudeCode, err := object(meta, "claudeCode")
	if err != nil {
		return nil, err
	}
	options, err := object(claudeCode, "options")
	if err != nil {
		return nil, err
	}
	settings, err := object(options, "settings")
	if err != nil {
		return nil, err
	}
	in, err := object(settings, "permissions")
	if err != nil {
		return nil, err
	}
	ask, _ := in["ask"].([]any)
	for _, t := range claudeAsks {
		ask = append(ask, t)
	}
	in["ask"] = ask
	// A tool the agent is not to have is not offered to the model at all.
	disallowed, _ := options["disallowedTools"].([]any)
	for _, r := range g.deny {
		if r.Path == "" {
			disallowed = append(disallowed, r.Tool)
		}
	}
	if len(g.allow) > 0 {
		tools, mcp := []any{}, false
		for _, r := range g.allow {
			if strings.HasPrefix(r.Tool, "mcp__") {
				mcp = true
			} else if !slices.Contains(tools, any(r.Tool)) {
				tools = append(tools, r.Tool)
			}
		}
		if profiled, ok := options["tools"].([]any); ok { // the profile's own list stays the limit
			tools = slices.DeleteFunc(tools, func(t any) bool { return !slices.Contains(profiled, t) })
		}
		options["tools"] = tools
		if !mcp {
			disallowed = append(disallowed, "mcp__*")
		}
	}
	if len(disallowed) > 0 {
		options["disallowedTools"] = disallowed
	}
	return meta, nil
}

// permits says whether the run's tool lists let the call through; only Claude has lists.
func (g *turnGate) permits(tool string, call acp.ToolCallUpdate) bool {
	if len(g.allow)+len(g.deny) == 0 {
		return true
	}
	named, real := g.relative(calledFile(call))
	if tool == "" || slices.ContainsFunc(g.deny, func(r harness.ToolRule) bool {
		if r.Path != "" && r.Tool == tool && (named == "" || real == "") {
			return true // outside the directory, or not to be told: a rule with a path cannot say it is not meant
		}
		return r.Matches(tool, named) || r.Matches(tool, real)
	}) {
		return false
	}
	return len(g.allow) == 0 || slices.ContainsFunc(g.allow, func(r harness.ToolRule) bool {
		return r.Matches(tool, named) && r.Matches(tool, real)
	})
}

// calledFile is the file a call of Claude's Read, Edit or Write names.
func calledFile(call acp.ToolCallUpdate) (file string) {
	if in, ok := call.RawInput.(map[string]any); ok {
		file, _ = in["file_path"].(string)
	}
	return file
}

func claudeTool(meta map[string]any) (tool string) {
	if cc, ok := meta["claudeCode"].(map[string]any); ok {
		tool, _ = cc["toolName"].(string)
	}
	return tool
}

func (a *acpClient) nameToolLocked(id string, meta map[string]any) {
	if tool := claudeTool(meta); tool != "" {
		if a.toolOf == nil {
			a.toolOf = map[string]string{}
		}
		a.toolOf[id] = tool
	}
}

// toolNameWait bounds the wait for a tool call's own line: a variable for tests.
var toolNameWait = 5 * time.Second

// toolName is the tool a permission request of Claude is about ("": not known, which no list lets
// through). The adapter names it in the request of an MCP tool, and otherwise in the tool call it
// sends first; the SDK hands requests over apart from updates, so that one may still be on its way.
func (a *acpClient) toolName(ctx context.Context, call acp.ToolCallUpdate) string {
	if tool := claudeTool(call.Meta); tool != "" {
		return tool
	}
	for deadline := time.Now().Add(toolNameWait); ; {
		a.mu.Lock()
		tool := a.toolOf[string(call.ToolCallId)]
		a.mu.Unlock()
		if tool != "" || time.Now().After(deadline) {
			return tool
		}
		select {
		case <-ctx.Done():
			return ""
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// relative is the file as the call names it and where that leads through links, both relative to the
// agent's directory; "" for what is outside of it.
func (g *turnGate) relative(file string) (named, real string) {
	if file == "" {
		return "", ""
	}
	if !filepath.IsAbs(file) {
		file = filepath.Join(g.dir, file)
	}
	inside := func(dir, f string) string {
		rel, err := filepath.Rel(dir, f)
		if err != nil || !filepath.IsLocal(rel) {
			return ""
		}
		return rel
	}
	file = filepath.Clean(file)
	named = inside(g.dir, file)
	dir, err := filepath.EvalSymlinks(g.dir)
	if err != nil {
		return named, ""
	}
	// The part that exists is resolved; what the call creates is below it.
	rest := ""
	for f := file; ; f = filepath.Dir(f) {
		if _, err := os.Lstat(f); err == nil {
			at, err := filepath.EvalSymlinks(f)
			if err != nil {
				return named, "" // a link to nowhere
			}
			return named, inside(dir, filepath.Join(at, rest))
		} else if !errors.Is(err, fs.ErrNotExist) || f == filepath.Dir(f) {
			return named, ""
		}
		rest = filepath.Join(filepath.Base(f), rest)
	}
}

// noteFiles remembers the attachments a message has: the agent reads them without asking.
func (a *acpClient) noteFiles(uploads []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.files == nil {
		a.files = map[string]bool{}
	}
	for _, f := range uploads {
		a.files[filepath.Join(workspaceRoot(), f)] = true
	}
}

// readsAttachment: the Read asked about is of one of the conversation's attachments, by its exact path and
// the file itself, not a link.
func (a *acpClient) readsAttachment(ctx context.Context, call acp.ToolCallUpdate) bool {
	file := calledFile(call)
	a.mu.Lock()
	known := a.files[file]
	a.mu.Unlock()
	if !known || a.toolName(ctx, call) != "Read" {
		return false
	}
	at, err := filepath.EvalSymlinks(file)
	if err != nil {
		return false
	}
	root, err := filepath.EvalSymlinks(workspaceRoot())
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(workspaceRoot(), file)
	return err == nil && at == filepath.Join(root, rel)
}

// onceOnly leaves out the answers that would let later calls through unasked.
func onceOnly(options []acp.PermissionOption) []acp.PermissionOption {
	return slices.DeleteFunc(slices.Clone(options), func(o acp.PermissionOption) bool { return o.Kind == acp.PermissionOptionKindAllowAlways })
}

// arm checks the opened session's mode; from here on another mode ends the run.
func (a *acpClient) arm(st acpSessionState) error {
	if now := sessionMode(st); now != a.gate.mode() {
		return fmt.Errorf("the agent is in mode %q, not in %q, and would not ask", now, a.gate.mode())
	}
	a.mu.Lock()
	a.gate.armed = true
	a.mu.Unlock()
	return nil
}

// modeChangedLocked ends the agent when it leaves the mode the run's permissions need.
func (a *acpClient) modeChangedLocked(now string) {
	if a.gate == nil || !a.gate.armed || now == "" || now == a.gate.mode() {
		return
	}
	a.gate.armed = false
	a.emit("[agent-runner] the agent went to mode " + now + ", where it does not ask: the run is stopped")
	if a.abort != nil {
		a.abort()
	}
}

func sessionMode(st acpSessionState) string {
	if m := optionMode(st.Options); m != "" {
		return m
	}
	if st.Modes != nil {
		return string(st.Modes.CurrentModeId)
	}
	return ""
}

func optionMode(options []acp.SessionConfigOption) string {
	if opt := acpx.ConfigOption(options, acp.SessionConfigOptionCategoryMode); opt != nil {
		return string(opt.CurrentValue)
	}
	return ""
}

// An agent may end its turn on a refusal (Codex does). One that the run's permissions gave, and no
// person, is followed by a prompt to go on: why it was refused, then goOn. maxGoOn bounds them in a row.
const (
	stoppedByTimeout  = "Nobody answered the permission request in time, so the action was refused. "
	stoppedBySettings = "The permissions of this message do not allow that action, so it was refused. "
	goOn              = "Do not try it again; go on with the task without it, and say what was left out."
	maxGoOn           = 5
)

// textSettings is the command of a harness that takes its prompt as an argument or on stdin, for a
// run with settings; why says what of them it cannot have.
func textSettings(cmdline string, run *model.Run) (_, why string) {
	switch cmd := parseHarnessCommand(cmdline); {
	case run.Settings.Permissions != nil:
		return "", "the harness asks nothing, permissions of a message cannot hold"
	case !cmd.runsClaude() || !strings.Contains(cmdline, "SANDBOX_INSTRUCTIONS"):
		return "", "the harness takes no instructions beside the message"
	case cmd.hasOption("--system-prompt-snapshot"):
		return cmdline, ""
	default:
		return cmd.withArgs("--system-prompt-snapshot off"), "" // see claudeMeta
	}
}

// settingsOf applies the run's settings to a client made from the profile.
func (a *acpClient) settingsOf(run *model.Run, command string) error {
	a.noteFiles(run.ChatFiles)
	if run.Settings == nil || run.Settings.Permissions == nil {
		return nil
	}
	p := run.Settings.Permissions
	gate, err := newTurnGate(p, command, harnessDir())
	if err != nil {
		return err
	}
	a.gate, a.permissions = gate, p.Mode
	if p.AskTimeout > 0 {
		a.askTimeout = time.Duration(p.AskTimeout) * time.Second
	}
	return nil
}
