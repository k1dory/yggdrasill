package httpapi

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// harness gives the sandbox a profile with the harness.
func (p *round2Pod) harness(t *testing.T, input, command, permissions string) {
	t.Helper()
	sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	sb.Launch = &model.Launch{Model: "small", HarnessInput: input, HarnessCommand: command, HarnessPermissions: permissions}
	if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
}

func (p *round2Pod) claude(t *testing.T) { p.harness(t, "acp", "claude-agent-acp", "") }

type fields = map[string]any

func (p *round2Pod) sayWith(t *testing.T, body fields) (r model.Run, delivery string) {
	t.Helper()
	var m struct {
		Run      model.Run `json:"run"`
		Delivery string    `json:"delivery"`
	}
	_ = json.Unmarshal(p.api(t, "POST", "/messages", body, 202), &m)
	return m.Run, m.Delivery
}

// takeAs claims the next run for a runner that can do what is named.
func (p *round2Pod) takeAs(t *testing.T, can string) (r model.Run) {
	t.Helper()
	resp, body := call(t, "GET", p.s.gateway.URL+"/agent/runs/next?wait=300ms", "", nil, p.headers("X-Runner-Can", can))
	if resp.StatusCode != http.StatusNoContent {
		if err := json.Unmarshal(body, &r); err != nil || resp.StatusCode != 200 {
			t.Fatalf("claim: %d %s", resp.StatusCode, body)
		}
	}
	return r
}

func ask(more ...any) fields {
	f := fields{"mode": "ask"}
	for i := 0; i < len(more); i += 2 {
		f[more[i].(string)] = more[i+1]
	}
	return f
}

// What the harness cannot be held to, or gives more than the profile, is refused before anything is
// accepted.
func TestSettingsAreRefusedOrNarrow(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	long := strings.Repeat("я", 16<<10)
	deny, allow := fields{"mode": "deny"}, fields{"mode": "allow"}
	tools := func(names ...string) fields { return fields{"deny_tools": names} }
	many := make([]string, 65)
	for i := range many {
		many[i] = "T"
	}
	for _, c := range []struct {
		name, input, command, profile string
		instructions                  string
		permissions                   any
		want                          int
	}{
		{"claude takes instructions", "acp", "claude-agent-acp", "", "x", nil, 202},
		{"32 KiB", "acp", "claude-agent-acp", "", long, nil, 202},
		{"more", "acp", "claude-agent-acp", "", long + "x", nil, 413},
		{"a NUL", "acp", "claude-agent-acp", "", "a\x00b", nil, 400},
		{"claude -p", "text", `claude -p "$SANDBOX_TASK"`, "", "x", nil, 202},
		{"codex keeps them in its session", "acp", "codex-acp", "", "x", nil, 400},
		{"opencode as well", "acp", "opencode acp", "", "x", nil, 400},
		{"hermes", "acp", "hermes acp", "", "x", nil, 400},
		{"another program", "text", "my-agent", "", "x", nil, 400},
		{"claude asks", "acp", "claude-agent-acp", "", "", ask("ask_timeout", 5), 202},
		{"codex asks", "acp", "codex-acp", "allow", "", ask(), 202},
		{"codex denies", "acp", "codex-acp", "ask", "", deny, 202},
		{"codex has no lists", "acp", "codex-acp", "", "", tools("Bash"), 400},
		{"opencode", "acp", "opencode acp", "", "", ask(), 400},
		{"hermes", "acp", "hermes acp", "", "", deny, 400},
		{"claude -p asks nobody", "text", "claude -p", "", "", deny, 400},
		{"a command around the agent", "acp", "sleep 1; claude-agent-acp", "", "", deny, 400},
		{"wider than ask", "acp", "claude-agent-acp", "ask", "", allow, 400},
		{"wider than deny", "acp", "claude-agent-acp", "deny", "", ask(), 400},
		{"the same", "acp", "opencode acp", "", "", allow, 202}, // changes nothing
		{"no such mode", "acp", "claude-agent-acp", "", "", fields{"mode": "maybe"}, 400},
		{"no such field", "acp", "claude-agent-acp", "", "", fields{"mod": "ask"}, 400},
		{"a timeout without ask", "acp", "claude-agent-acp", "", "", fields{"mode": "deny", "ask_timeout": 5}, 400},
		{"a long timeout", "acp", "claude-agent-acp", "", "", ask("ask_timeout", 3601), 400},
		{"tools", "acp", "claude-agent-acp", "", "", tools("Bash", "mcp__docs__write", "Edit(reports/**)"), 202},
		{"a rule for a command", "acp", "claude-agent-acp", "", "", tools("Bash(rm *)"), 400},
		{"a path outside", "acp", "claude-agent-acp", "", "", tools("Edit(../x)"), 400},
		{"too many tools", "acp", "claude-agent-acp", "", "", fields{"allow_tools": many}, 400},
	} {
		p.harness(t, c.input, c.command, c.profile)
		for path, body := range map[string]fields{"/messages": {"text": "hi"}, "/runs": {"task": "hi"}} {
			if c.instructions != "" {
				body["instructions"] = c.instructions
			}
			if c.permissions != nil {
				body["permissions"] = c.permissions
			}
			before := len(p.waiting(t))
			resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+path, "t0k", body, nil)
			if resp.StatusCode != c.want || c.want >= 400 && len(p.waiting(t)) != before {
				t.Errorf("%s, %s: %d %.300s", c.name, path, resp.StatusCode, out)
			}
			if c.want >= 400 && (c.instructions != "" && len(c.instructions) > 3 && strings.Contains(string(out), c.instructions[:4]) || !strings.Contains(string(out), `"request_id"`)) {
				t.Errorf("%s, %s: %.300s", c.name, path, out)
			}
			for _, r := range p.queuedIDs(t) {
				if _, err := p.s.orch.CancelRun(t.Context(), p.sb.ID, r); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

func (p *round2Pod) queuedIDs(t *testing.T) (ids []string) {
	t.Helper()
	runs, err := p.base.ListRuns(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(runs, func(a, b *model.Run) int { return a.CreatedAt.Compare(b.CreatedAt) })
	for _, r := range runs {
		if r.Status == model.RunQueued {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

// A message with other settings is the next run of the session, and those after it do not overtake it.
func TestAMessageWithOtherSettingsIsTheNextRun(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	const can = "turn-settings"
	first := p.takeAs(t, can)
	brief := fields{"text": "one", "instructions": "Be brief.", "permissions": ask("deny_tools", []string{"Write", "Bash"})}
	next, how := p.sayWith(t, brief)
	if how != "resumed" || next.ID == first.ID || next.ResumeOf != first.ID {
		t.Fatalf("other settings: %s %+v", how, next)
	}
	// Equal in content, in another order: the same run.
	if r, how := p.sayWith(t, fields{"text": "two", "instructions": "Be brief.", "permissions": ask("deny_tools", []string{"Bash", "Write", "Bash"})}); how != "input" || r.ID != next.ID {
		t.Fatalf("the same settings: %s %s, want %s", how, r.ID, next.ID)
	}
	plain, how := p.sayWith(t, fields{"text": "three"})
	if how != "resumed" || plain.ID == first.ID || plain.ID == next.ID {
		t.Fatalf("a later one without settings: %s %+v", how, plain)
	}
	if got := p.queuedIDs(t); !slices.Equal(got, []string{next.ID, plain.ID}) {
		t.Fatalf("order %v", got)
	}
	p.end(t, first, "s1")
	got := p.takeAs(t, can)
	if got.ID != next.ID || got.Session != "s1" || got.Settings == nil || got.Settings.Instructions != "Be brief." || !slices.Equal(got.Settings.Permissions.DenyTools, []string{"Bash", "Write"}) {
		t.Fatalf("claimed %+v %+v", got, got.Settings)
	}
	// In the open run: equal ones join it, once nothing waits.
	p.end(t, got, "s1")
	last := p.takeAs(t, can)
	if last.ID != plain.ID || last.Settings != nil {
		t.Fatalf("claimed %+v", last)
	}
	if r, how := p.sayWith(t, fields{"text": "four"}); how != "input" || r.ID != last.ID {
		t.Fatalf("without settings again: %s %s", how, r.ID)
	}
}

// A runner of an older release is not handed a run it would run without the settings; the
// conversation says what became of the message.
func TestAnOlderRunnerIsNotGivenARunWithSettings(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s1")
	r, _ := p.sayWith(t, fields{"text": "x", "permissions": ask()})
	plain, _ := p.sayWith(t, fields{"text": "y"})
	if got := p.takeAs(t, "switch-model"); got.ID != plain.ID {
		t.Fatalf("claimed %+v, want the run without settings", got)
	}
	p.runID = r.ID
	if got := p.run(t); got.Status != model.RunFailed {
		t.Fatalf("status %s", got.Status)
	}
	if out := p.events(t, model.EventRunOutput); len(out) != 1 || !strings.Contains(out[0].Data, "unprocessed") || !strings.Contains(out[0].Data, "Restart the sandbox") {
		t.Fatalf("said %+v", out)
	}
}

// Instructions are in the run alone: in no list, event or message, and not after the deletion of the
// conversation, stored answers included.
func TestInstructionsAreInTheRunAlone(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, "x")
	send := func() (model.Run, string) {
		resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k",
			fields{"text": "hi", "chat": chat, "instructions": confidential}, map[string]string{"Idempotency-Key": "k"})
		var m struct{ Run model.Run }
		if err := json.Unmarshal(body, &m); err != nil || resp.StatusCode != 202 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
		return m.Run, string(body)
	}
	r, _ := send()
	if got := p.takeAs(t, "turn-settings"); got.ID != r.ID {
		t.Fatalf("claimed %+v", got)
	}
	p.end(t, r, "s2")
	p.hears(t, "/runs", "/messages", "/messages?raw=true&chat="+chat, "/chats")
	if body := p.api(t, "GET", "/runs/"+r.ID, nil, 200); !strings.Contains(string(body), confidential) {
		t.Fatalf("the run: %s", body)
	}
	evs, err := p.base.QueryEvents(t.Context(), store.Filter{SandboxID: p.sb.ID, Limit: 1000})
	if b, _ := json.Marshal(evs); err != nil || strings.Contains(string(b), confidential) {
		t.Fatalf("events: %s %v", b, err)
	}
	p.api(t, "DELETE", "/chats/"+chat, nil, 204)
	p.hears(t, "/runs/"+r.ID)
	if again, body := send(); again.ID != r.ID || strings.Contains(body, confidential) {
		t.Fatalf("retry: %s", body)
	}
	if p.logged(t) {
		t.Fatal("still stored")
	}
}

// The runner learns which attachments the conversation has when the agent is to ask.
func TestTheRunnerLearnsTheAttachmentsOfTheChat(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, "other")
	p.sayWith(t, fields{"text": "a", "chat": chat, "attachments": []string{"uploads/theirs.txt"}})
	p.end(t, p.takeAs(t, "turn-settings"), "s2")
	p.sayWith(t, fields{"text": "b", "attachments": []string{"uploads/mine.txt"}})
	if r := p.takeAs(t, "turn-settings"); len(r.ChatFiles) != 0 {
		t.Fatalf("an agent that does not ask: %v", r.ChatFiles)
	} else {
		p.end(t, r, "s-main")
	}
	p.sayWith(t, fields{"text": "c", "permissions": ask()})
	if r := p.takeAs(t, "turn-settings"); !slices.Equal(r.ChatFiles, []string{"uploads/mine.txt"}) {
		t.Fatalf("files %v", r.ChatFiles)
	}
}

func TestSettingsInAMultipartMessage(t *testing.T) {
	p := newRound2Pod(t)
	p.claude(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	send := func(permissions string) (int, model.Run, string) {
		var b bytes.Buffer
		w := multipart.NewWriter(&b)
		for k, v := range map[string]string{"text": "hi", "instructions": "Be brief.", "permissions": permissions} {
			_ = w.WriteField(k, v)
		}
		_ = w.Close()
		resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", b.String(), map[string]string{"Content-Type": w.FormDataContentType()})
		var m struct{ Run model.Run }
		_ = json.Unmarshal(body, &m)
		return resp.StatusCode, m.Run, string(body)
	}
	for _, bad := range []string{"ask", `{"mode":"ask"} {}`, `{"mode":"never"}`, `{"mod":"ask"}`, `[]`} {
		if code, _, body := send(bad); code != 400 {
			t.Errorf("%s: %d %s", bad, code, body)
		}
	}
	code, r, body := send(`{"mode":"ask"}`)
	if code != 202 || r.Settings == nil || r.Settings.Instructions != "Be brief." || r.Settings.Permissions.Mode != "ask" {
		t.Fatalf("%d %s", code, body)
	}
}
