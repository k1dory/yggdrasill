package orchestrator

import (
	"testing"

	"agent-sandbox/internal/harness"
)

func TestATaskWithoutOneOfItsMessages(t *testing.T) {
	file := func(text, path string) string { return harness.WithAttachments(text, []string{path}) }
	a, b := file("a", "/workspace/uploads/1"), file("b", "/workspace/uploads/2")
	for name, c := range map[string]struct {
		task  string
		texts []string
		i     int
		want  string // "": it cannot be told
	}{
		"first":                       {"yes\n\nno", []string{"yes", "no"}, 0, "no"},
		"last":                        {"yes\n\nno", []string{"yes", "no"}, 1, "yes"},
		"after a task":                {"head\n\nyes\n\ntruly\n\nyes, but", []string{"yes", "truly\n\nyes, but"}, 0, "head\n\ntruly\n\nyes, but"},
		"the text is in the head too": {"head\n\nyes\n\nyes", []string{"yes"}, 0, "head\n\nyes"},
		"joined files":                {joinMessages([]string{a, b}), []string{a, b}, 0, b},
		"joined, then one more":       {joinMessages([]string{a, b}) + "\n\nc", []string{a, b, "c"}, 1, a + "\n\nc"},
		"the one more":                {joinMessages([]string{a, b}) + "\n\nc", []string{a, b, "c"}, 2, joinMessages([]string{a, b})},
		"one unknown at the end":      {"yes\n\nno\n\nunknown yes", []string{"yes", "no"}, 0, ""},
		"one unknown between":         {"yes\n\nunknown\n\nno", []string{"yes", "no"}, 0, ""},
		"alone":                       {"yes", []string{"yes"}, 0, ""},
	} {
		if got, ok := withoutText(c.task, c.texts, c.i); got != c.want || ok != (c.want != "") {
			t.Errorf("%s: %q %v, want %q", name, got, ok, c.want)
		}
	}
}
