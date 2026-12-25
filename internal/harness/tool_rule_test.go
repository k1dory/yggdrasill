package harness

import "testing"

func TestToolRules(t *testing.T) {
	for _, s := range []string{"", "a b", "Bash(ls)", "Edit(", "Edit()", "Edit(a", "Edit(/etc/**)", "Edit(../a)", "Edit(..)", "Edit(a/../b)", "Edit(a//b)", "Edit(a)x",
		"Read(a)", "mcp__s__t(a)", "Edit(a[1])", "Edit(a{b,c})", `Edit(a\*)`, "Edit(a\nb)", "mcp__*", "*", "-x"} {
		if r, ok := ParseToolRule(s); ok {
			t.Errorf("%q is taken as %+v", s, r)
		}
	}
	for _, c := range []struct {
		rule, tool, file string
		want             bool
	}{
		{"Bash", "Bash", "", true}, {"Bash", "BashOutput", "", false}, {"mcp__docs__read", "mcp__docs__read", "", true}, {"mcp__docs__read", "mcp__docs__read_all", "", false},
		{"Edit", "Edit", "", true}, {"Edit(a.txt)", "Edit", "a.txt", true}, {"Edit(./a.txt)", "Edit", "a.txt", true}, {"Edit(a.txt)", "Edit", "aXtxt", false},
		{"Edit(a.txt)", "Write", "a.txt", false}, {"Edit(a.txt)", "Edit", "", false},
		{"Edit(reports/**)", "Edit", "reports/a", true}, {"Edit(reports/**)", "Edit", "reports/a/b.txt", true}, {"Edit(reports/**)", "Edit", "my/reports/a", false}, {"Edit(reports/**)", "Edit", "reports2/a", false},
		{"Edit(*.md)", "Edit", "a.md", true}, {"Edit(*.md)", "Edit", "b/a.md", false}, {"Edit(**/*.md)", "Edit", "a.md", true}, {"Edit(**/*.md)", "Edit", "c/b/a.md", true}, {"Edit(**/*.md)", "Edit", "a.mdx", false},
		{"Edit(a?.txt)", "Edit", "ab.txt", true}, {"Edit(a?.txt)", "Edit", "a/.txt", false}, {"Edit(отчёты/*)", "Edit", "отчёты/июль", true}, {"Edit(**)", "Edit", "a/b\nc", true},
	} {
		r, ok := ParseToolRule(c.rule)
		if got := r.Matches(c.tool, c.file); !ok || got != c.want {
			t.Errorf("%s on %s %q: %v (parsed %v)", c.rule, c.tool, c.file, got, ok)
		}
	}
}

func TestPermissionAgent(t *testing.T) {
	for c, want := range map[string]string{"claude-agent-acp": AgentClaude, " /usr/bin/codex-acp --x ": AgentCodex, "opencode acp": "", "claude -p": "", "": "",
		"claude-agent-acp; echo": "", "X=1 claude-agent-acp": "", "sh -c 'codex-acp'": "", "codex-acp $X": "", "my-claude-agent-acp": ""} {
		if got := PermissionAgent(c); got != want {
			t.Errorf("%q: %q, want %q", c, got, want)
		}
	}
}
