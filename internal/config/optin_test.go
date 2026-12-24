package config

import (
	"os"
	"path/filepath"
	"testing"
)

// git_sync.enabled and ci_auth.enabled tell "left out" from "false": left out, a server keeps
// what it already uses.
func TestIntegrationSettingsTellUnsetFromOff(t *testing.T) {
	yes, no := true, false
	for raw, want := range map[string]*bool{"": nil, "git_sync:\n  enabled: false\nci_auth:\n  enabled: false\n": &no, "git_sync:\n  enabled: true\nci_auth:\n  enabled: true\n": &yes} {
		path := filepath.Join(t.TempDir(), "c.yaml")
		if err := os.WriteFile(path, []byte("api_token: x\nruntime: fake\npolicies_dir: policies\n"+raw), 0o644); err != nil {
			t.Fatal(err)
		}
		c, err := Load(path)
		if err != nil {
			t.Fatal(err)
		}
		for name, got := range map[string]*bool{"git_sync": c.GitSync.Enabled, "ci_auth": c.CIAuth.Enabled} {
			if (got == nil) != (want == nil) || got != nil && *got != *want {
				t.Errorf("%q: %s.enabled = %v, want %v", raw, name, got, want)
			}
		}
	}
}
