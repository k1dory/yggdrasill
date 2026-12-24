package harness

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestToolFieldIsBounded(t *testing.T) {
	for name, v := range map[string]any{
		"text":      strings.Repeat("a", 40<<10),
		"escapes":   strings.Repeat("\"\\\n<&\x00", 5<<10),
		"wide":      strings.Repeat("жы€\u2028", 5<<10),
		"structure": map[string]any{"command": strings.Repeat("a", 40<<10)},
	} {
		f, cut := ToolField(v)
		var text string
		if !cut || len(f) > MaxToolField || len(f) < MaxToolField-16 || json.Unmarshal(f, &text) != nil {
			t.Errorf("%s: truncated %v, %d bytes", name, cut, len(f))
		}
		if s, ok := v.(string); ok && !strings.HasPrefix(s, text) {
			t.Errorf("%s: not the beginning of the text", name)
		}
	}
	if f, cut := ToolField(map[string]any{"path": "a"}); string(f) != `{"path":"a"}` || cut {
		t.Errorf("a small value: %s %v", f, cut)
	}
	for _, v := range []any{nil, "", map[string]any{}} {
		if f, _ := ToolField(v); f != nil {
			t.Errorf("%#v says nothing, got %s", v, f)
		}
	}
}

func TestToolTurn(t *testing.T) {
	const (
		call   = `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"ls"}}]}}`
		result = `{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":[{"type":"text","text":"no"},{"type":"text","text":"such"}]}]}}`
		two    = `{"type":"assistant","message":{"content":[{"type":"tool_use","id":"a","name":"Read","input":{}},{"type":"tool_use","id":"b","name":"Grep","input":{}}]}}`
		acp    = `{"type":"acp.tool_update","tool_call_id":"t2","status":"completed","input":{"a":1},"output":"ok","locations":[{"path":"/w/a"}]}`
	)
	for _, c := range []struct{ line, keep, role, text, data string }{
		{call, ToolIOFull, "tool", "Bash", `{"type":"acp.tool_call","tool_call_id":"t1","title":"Bash","status":"pending","input":{"command":"ls"}}`},
		{call, "", "tool", "Bash", `{"type":"acp.tool_call","tool_call_id":"t1","title":"Bash","status":"pending"}`},
		{result, ToolIOFull, RoleToolUpdate, "failed", `{"type":"acp.tool_update","tool_call_id":"t1","status":"failed","output":"no\nsuch"}`},
		{result, ToolIOInput, RoleToolUpdate, "failed", `{"type":"acp.tool_update","tool_call_id":"t1","status":"failed"}`},
		{two, "", "tool", "Read, Grep", `{"calls":[{"type":"acp.tool_call","tool_call_id":"a","title":"Read","status":"pending"},{"type":"acp.tool_call","tool_call_id":"b","title":"Grep","status":"pending"}],"type":"tools"}`},
		{acp, ToolIOInput, RoleToolUpdate, "completed", `{"type":"acp.tool_update","tool_call_id":"t2","status":"completed","input":{"a":1},"locations":[{"path":"/w/a"}]}`},
		{acp, ToolIOOff, RoleToolUpdate, "completed", `{"type":"acp.tool_update","tool_call_id":"t2","status":"completed"}`},
		{`{"type":"user","message":{"role":"user","content":"about tool_result: \"tool_result\""}}`, ToolIOFull, "", "", ""},
		{`{"type":"acp.message","text":"\"tool_use\""}`, ToolIOFull, "", "", ""},
		{`plain "tool_use"`, ToolIOFull, "", "", ""},
	} {
		role, text, data := ToolTurn(c.line, c.keep)
		if role != c.role || text != c.text || string(data) != c.data {
			t.Errorf("%s (%q):\n got %q %q %s\nwant %q %q %s", c.line, c.keep, role, text, data, c.role, c.text, c.data)
		}
	}
}
