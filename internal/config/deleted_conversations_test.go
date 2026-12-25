package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDeletedConversations(t *testing.T) {
	for v, want := range map[string]string{"": "keep", "deleted_conversations: keep": "keep", "deleted_conversations: delete": "delete",
		"deleted_conversations: erase": "", "deleted_conversations: true": ""} {
		path := filepath.Join(t.TempDir(), "c.yaml")
		if err := os.WriteFile(path, []byte("runtime: fake\nsandbox: {"+v+"}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(path)
		if want == "" && err == nil || want != "" && (err != nil || c.Sandbox.DeletedConversations != want) {
			t.Errorf("%q: %v", v, err)
		}
	}
}
