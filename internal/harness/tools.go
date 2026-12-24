package harness

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// What a profile keeps of the agent's tool calls beside their names, status and diffs
// (spec.harness.tool_io). Arguments and results may carry secrets, so nothing is kept unless asked.
const (
	ToolIOOff   = "off"   // the default
	ToolIOInput = "input" // the arguments and the files a call touches
	ToolIOFull  = "full"  // and the results
)

// MaxToolField bounds the arguments, and the result, of one tool call as JSON. What is over is cut
// and marked (input_truncated, output_truncated); the rest is not kept anywhere.
const MaxToolField = 16 << 10

// RoleToolUpdate is the progress or the result of a tool call (only with tools=full).
const RoleToolUpdate = "tool_update"

// ACPLocation is a file a tool call reads or writes.
type ACPLocation struct {
	Path string `json:"path"`
	Line *int   `json:"line,omitempty"`
}

// ToolField is v as JSON within MaxToolField. A larger value becomes a string: the beginning of the
// text, or of the JSON of anything else. nil for a value that says nothing.
func ToolField(v any) (field json.RawMessage, truncated bool) {
	switch x := v.(type) {
	case nil:
		return nil, false
	case string:
		if x == "" {
			return nil, false
		}
	case map[string]any:
		if len(x) == 0 {
			return nil, false
		}
	}
	b, err := json.Marshal(v)
	if err != nil || string(b) == "null" {
		return nil, false
	}
	if len(b) <= MaxToolField {
		return b, false
	}
	text, ok := v.(string)
	if !ok {
		text = string(b)
	}
	size, end := len(`""`), 0
	for i, r := range text {
		n := utf8.RuneLen(r)
		switch {
		case r == '"', r == '\\', r == '\n', r == '\r', r == '\t':
			n = 2
		case r == utf8.RuneError, r < 0x20, r == '<', r == '>', r == '&', r == '\u2028', r == '\u2029':
			n = len(`\u0000`)
		}
		if size += n; size > MaxToolField {
			break
		}
		_, w := utf8.DecodeRuneInString(text[i:])
		end = i + w
	}
	b, _ = json.Marshal(text[:end])
	return b, true
}

// ToolTurn reads one output line as a turn about a tool call, for a client that asked for all of them
// (tools=full): role "tool" for a call, "tool_update" for its progress or result, "" for any other
// line. data is the call as an ACP line, whichever harness wrote it; keep (ToolIO…) says which of
// the arguments and results it carries. Understood: the ACP lines and Claude Code's tool_use and
// tool_result blocks. A line with several blocks is a "tools" object with the calls in it.
func ToolTurn(line, keep string) (role, text string, data json.RawMessage) {
	t := strings.TrimSpace(line)
	if len(t) < 2 || t[0] != '{' {
		return "", "", nil
	}
	var calls []ACPLine
	if l, ok := parseACP(t); ok {
		if l.Type != ACPToolCall && l.Type != ACPToolUpdate {
			return "", "", nil
		}
		calls = []ACPLine{l}
	} else if strings.Contains(t, `"tool_use"`) || strings.Contains(t, `"tool_result"`) {
		calls = claudeTools(t)
	}
	if len(calls) == 0 {
		return "", "", nil
	}
	var names []string
	for i := range calls {
		c := &calls[i]
		if keep != ToolIOFull {
			c.Output, c.OutputTruncated = nil, false
			if keep != ToolIOInput {
				c.Input, c.InputTruncated, c.Locations = nil, false, nil
			}
		}
		name := c.Title
		if name == "" {
			name = c.Status
		}
		names = append(names, name)
	}
	role = "tool"
	if calls[0].Type == ACPToolUpdate {
		role = RoleToolUpdate
	}
	var v any = calls[0]
	if len(calls) > 1 {
		v = map[string]any{"type": "tools", "calls": calls}
	}
	data, _ = json.Marshal(v)
	return role, strings.Join(names, ", "), data
}

// claudeTools reads the tool_use blocks of an assistant line, or the tool_result blocks of a user one.
func claudeTools(t string) (calls []ACPLine) {
	var v struct {
		Type    string `json:"type"`
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
	}
	var blocks []struct {
		Type      string `json:"type"`
		ID        string `json:"id"`
		Name      string `json:"name"`
		Input     any    `json:"input"`
		ToolUseID string `json:"tool_use_id"`
		Content   any    `json:"content"`
		IsError   bool   `json:"is_error"`
	}
	if json.Unmarshal([]byte(t), &v) != nil || json.Unmarshal(v.Message.Content, &blocks) != nil {
		return nil
	}
	for _, b := range blocks {
		switch {
		case v.Type == "assistant" && b.Type == "tool_use":
			l := ACPLine{Type: ACPToolCall, ToolCallID: b.ID, Title: b.Name, Status: "pending"}
			l.Input, l.InputTruncated = ToolField(b.Input)
			calls = append(calls, l)
		case v.Type == "user" && b.Type == "tool_result":
			l := ACPLine{Type: ACPToolUpdate, ToolCallID: b.ToolUseID, Status: "completed"}
			if b.IsError {
				l.Status = "failed"
			}
			l.Output, l.OutputTruncated = ToolField(blockText(b.Content))
			calls = append(calls, l)
		}
	}
	return calls
}

// blockText is the text of a tool_result's content: a string, or text blocks joined. Content with
// nothing but other blocks is kept as it is.
func blockText(content any) any {
	blocks, ok := content.([]any)
	if !ok {
		return content
	}
	var texts []string
	for _, b := range blocks {
		if m, ok := b.(map[string]any); ok && m["type"] == "text" {
			if s, ok := m["text"].(string); ok {
				texts = append(texts, s)
			}
		}
	}
	if len(texts) == 0 {
		return content
	}
	return strings.Join(texts, "\n")
}
