package main

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	acp "github.com/coder/acp-go-sdk"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// toolIO is what the runner writes of tool calls' arguments and results (harness.tool_io), with the
// secrets it knows masked. The zero value keeps nothing.
type toolIO struct {
	keep string
	mask *strings.Replacer // nil: nothing to mask
	// calls are the fields not written yet, by tool call: an agent reports a call in many updates,
	// and what it has is written with the call's next status line, the result with the last one.
	// No line is written for them alone, only for a new title (retitled).
	calls map[string]*toolFields
}

type toolFields struct {
	line  harness.ACPLine // input, output, locations and their flags
	title string          // as written last
}

// maxToolTitle bounds a title written for itself: it may be a whole script.
const maxToolTitle = 4 << 10

const masked = "[masked]"

// minSecret is the length from which a value is masked: a shorter one would take ordinary words
// and numbers with it.
const minSecret = 8

// newToolIO reads $HARNESS_TOOL_IO; env is the harness's environment.
func newToolIO(env []string) toolIO {
	t := toolIO{keep: os.Getenv("HARNESS_TOOL_IO")}
	if t.keep != harness.ToolIOInput && t.keep != harness.ToolIOFull {
		return toolIO{}
	}
	t.mask = masker(append(envSecrets(env), podSecrets()...))
	return t
}

// auth is a word of the name: GIT_AUTHOR_NAME is no secret.
var secretName = regexp.MustCompile(`(?i)(token|secret|passw|credential|authorization|(^|_)(o|basic)?auth(_|$)|(api|access|private|secret)_?key)`)

// secretPlace is the name of a variable that says where a secret is, not what it is.
var secretPlace = regexp.MustCompile(`(?i)_(file|path|dir|url|method|sock)$`)

// envSecrets are the values of the variables whose name says they are secret, and the passwords of
// the URLs in any of them.
func envSecrets(env []string) (out []string) {
	for _, kv := range env {
		name, v, _ := strings.Cut(kv, "=")
		if secretName.MatchString(name) && !secretPlace.MatchString(name) && !model.PlatformEnv(name) {
			out = append(out, v)
		}
		if strings.Contains(v, "://") {
			if u, err := url.Parse(v); err == nil && u.User != nil {
				if p, ok := u.User.Password(); ok {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

// podSecrets are the pod's own: the private key of its identity (line by line, as a tool may print
// any part) and the service account token it was bootstrapped with.
func podSecrets() (out []string) {
	keys, _ := filepath.Glob(filepath.Join(certDir(), "*"))
	for _, f := range keys {
		if b, err := os.ReadFile(f); err == nil && strings.Contains(string(b), "PRIVATE KEY-----") {
			for _, l := range strings.Fields(string(b)) {
				if len(l) >= 32 {
					out = append(out, l)
				}
			}
		}
	}
	tokens, _ := filepath.Glob("/var/run/secrets/tokens/*")
	for _, f := range tokens {
		if b, err := os.ReadFile(f); err == nil {
			out = append(out, strings.TrimSpace(string(b)))
		}
	}
	return out
}

// masker replaces the values, also as they are written inside a JSON string and in a URL.
func masker(values []string) *strings.Replacer {
	var all []string
	for _, v := range values {
		if len(v) < minSecret {
			continue
		}
		quoted, _ := json.Marshal(v)
		all = append(all, v, string(quoted[1:len(quoted)-1]), url.QueryEscape(v))
	}
	if len(all) == 0 {
		return nil
	}
	// The longest first: a value that begins with another is masked whole.
	slices.SortFunc(all, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(a, b)
	})
	var pairs []string
	for _, v := range slices.Compact(all) {
		pairs = append(pairs, v, masked)
	}
	return strings.NewReplacer(pairs...)
}

// text masks one string: a tool's text, or a whole line of a harness that writes its own.
func (t *toolIO) text(s string) string {
	if t.mask == nil {
		return s
	}
	return t.mask.Replace(s)
}

// value masks every string of a decoded JSON value.
func (t *toolIO) value(v any) any {
	switch x := v.(type) {
	case string:
		return t.text(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = t.value(x[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k := range x {
			out[t.text(k)] = t.value(x[k])
		}
		return out
	}
	return v
}

// saw takes what an update says of a call; the fields are put on a line by put.
func (t *toolIO) saw(id string, input, output any, content []acp.ToolCallContent, locations []acp.ToolCallLocation) {
	if t.keep == "" {
		return
	}
	c := t.calls[id]
	if c == nil {
		c = &toolFields{}
		if t.calls == nil {
			t.calls = map[string]*toolFields{}
		}
		t.calls[id] = c
	}
	if f, cut := harness.ToolField(t.value(input)); f != nil {
		c.line.Input, c.line.InputTruncated = f, cut
	}
	if len(locations) > 0 {
		c.line.Locations = nil
		for _, l := range locations[:min(len(locations), maxToolLocations)] {
			c.line.Locations = append(c.line.Locations, harness.ACPLocation{Path: t.text(l.Path), Line: l.Line})
		}
	}
	if t.keep != harness.ToolIOFull {
		return
	}
	if output == nil {
		var texts []string
		for _, b := range content {
			if b.Content != nil && b.Content.Content.Text != nil {
				texts = append(texts, b.Content.Content.Text.Text)
			}
		}
		if len(texts) > 0 {
			output = strings.Join(texts, "\n")
		}
	}
	if f, cut := harness.ToolField(t.value(output)); f != nil {
		c.line.Output, c.line.OutputTruncated = f, cut
	}
}

// maxToolLocations bounds the files named on one line.
const maxToolLocations = 100

// put moves what is known of the call to its line l, which is about to be written: what the call
// works on with any line, its result with the one that ends it.
func (t *toolIO) put(l *harness.ACPLine) {
	c := t.calls[l.ToolCallID]
	if c == nil {
		return
	}
	l.Input, l.InputTruncated, l.Locations = c.line.Input, c.line.InputTruncated, c.line.Locations
	c.line.Input, c.line.InputTruncated, c.line.Locations = nil, false, nil
	if l.Status == string(acp.ToolCallStatusCompleted) || l.Status == string(acp.ToolCallStatusFailed) {
		l.Output, l.OutputTruncated = c.line.Output, c.line.OutputTruncated
		delete(t.calls, l.ToolCallID)
	}
}

// titled is the title of a call as it is written, which it remembers.
func (t *toolIO) titled(id, title string) string {
	title = t.text(title)
	if c := t.calls[id]; c != nil && title != "" {
		c.title = title
	}
	return title
}

// retitled is the title to write for itself, "" for none: an agent creates a call before its
// arguments are there (Claude: "Terminal") and then names it by them (the command). So it is written
// only where the arguments are kept.
func (t *toolIO) retitled(id, title string) string {
	c := t.calls[id]
	if c == nil || title == "" || t.text(title) == c.title {
		return ""
	}
	title = t.titled(id, title)
	if len(title) > maxToolTitle {
		title = strings.ToValidUTF8(title[:maxToolTitle], "") + "…"
	}
	return title
}
