package harness

import (
	"path"
	"regexp"
	"strings"
	"unicode"
)

// ToolRule names a tool of the agent, or only its use on the files a path pattern matches:
// Edit(reports/**), relative to the agent's directory.
type ToolRule struct {
	Tool string
	Path string // "": wherever
}

var toolNameRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,127}$`)

// PathTools are the tools whose rule may have a path: those that write the one file they name. A
// pattern for a command would be no limit: the same can be written in many ways.
var PathTools = []string{"Edit", "Write"}

// ParseToolRule reads Tool or Tool(pattern); ok is false for anything else.
func ParseToolRule(s string) (r ToolRule, ok bool) {
	tool, rest, scoped := strings.Cut(s, "(")
	if !toolNameRe.MatchString(tool) {
		return r, false
	}
	if !scoped {
		return ToolRule{Tool: tool}, true
	}
	p, closed := strings.CutSuffix(rest, ")")
	p = strings.TrimPrefix(p, "./")
	if !closed || tool != PathTools[0] && tool != PathTools[1] || p == "" || len(p) > 512 || p != path.Clean(p) ||
		strings.HasPrefix(p, "/") || p == ".." || strings.HasPrefix(p, "../") || strings.ContainsAny(p, `()[]{}\`) || strings.ContainsFunc(p, unicode.IsControl) {
		return r, false
	}
	return ToolRule{Tool: tool, Path: p}, true
}

// Matches says whether the rule is about the tool used on the file rel (relative to the agent's
// directory, clean; "": the call names none).
func (r ToolRule) Matches(tool, rel string) bool {
	if r.Tool != tool {
		return false
	}
	return r.Path == "" || rel != "" && globRe(r.Path).MatchString(rel)
}

// globRe: ** is any path, * and ? stay in one name.
func globRe(p string) *regexp.Regexp {
	var b strings.Builder
	b.WriteString(`(?s)^`)
	for i := 0; i < len(p); i++ { // by bytes: what is not special is copied, multi-byte or not
		switch {
		case strings.HasPrefix(p[i:], "**/"):
			b.WriteString(`(?:.*/)?`)
			i += 2
		case strings.HasPrefix(p[i:], "**"):
			b.WriteString(`.*`)
			i++
		case p[i] == '*':
			b.WriteString(`[^/]*`)
		case p[i] == '?':
			b.WriteString(`[^/]`)
		default:
			if p[i] < 0x80 {
				b.WriteString(regexp.QuoteMeta(p[i : i+1]))
			} else {
				b.WriteByte(p[i])
			}
		}
	}
	b.WriteString(`$`)
	return regexp.MustCompile(b.String())
}
