package harness

import (
	"slices"
	"testing"
)

func TestAttachedUploads(t *testing.T) {
	one := WithAttachments("see", []string{"/workspace/uploads/a.txt", "/workspace/repo/b.go", "/workspace/uploads/dir/c d.txt"})
	for name, c := range map[string]struct {
		text string
		want []string
	}{
		"none":               {"see /workspace/uploads/a.txt", nil},
		"one message":        {one, []string{"uploads/a.txt", "uploads/dir/c d.txt"}},
		"text after a list":  {one + "\n\nand\n- /workspace/uploads/not-attached.txt", []string{"uploads/a.txt", "uploads/dir/c d.txt"}},
		"messages in a task": {one + "\n\n" + WithAttachments("", []string{"/workspace/uploads/z.txt"}), []string{"uploads/a.txt", "uploads/dir/c d.txt", "uploads/z.txt"}},
		"escapes":            {"x\n\nAttached files:\n- /workspace/uploads/../secret", nil},
		"the directory":      {"x\n\nAttached files:\n- /workspace/uploads", nil},
	} {
		if got := AttachedUploads(c.text); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}
