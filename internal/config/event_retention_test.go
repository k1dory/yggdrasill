package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestEventRetention(t *testing.T) {
	load := func(v string) (*Config, error) {
		path := filepath.Join(t.TempDir(), "c.yaml")
		if err := os.WriteFile(path, []byte("runtime: fake\nsandbox: {"+v+"}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return Load(path)
	}
	for v, want := range map[string]time.Duration{"": 0, "event_retention: 0s": 0, "event_retention: 2160h": 2160 * time.Hour} {
		if c, err := load(v); err != nil || c.Sandbox.EventRetention != want {
			t.Errorf("%q: %v", v, err)
		}
	}
	for _, v := range []string{"event_retention: 1h", "event_retention: -48h"} {
		if _, err := load(v); err == nil {
			t.Errorf("%q must be refused", v)
		}
	}
}
