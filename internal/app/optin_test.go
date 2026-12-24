package app

import (
	"context"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// An integration is off on a new installation and stays on where it is in use; the setting,
// once there, decides alone.
func TestOptInKeepsWhatAnInstallationUses(t *testing.T) {
	ctx := context.Background()
	yes, no := true, false
	used := store.NewMemory()
	if err := used.PutItem(ctx, &model.CatalogItem{Kind: model.KindGitRepository, Tenant: "alice", Name: "config", Spec: []byte(`{}`)}, 0); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		st         *store.Memory
		setting    *bool
		configured bool
		want       bool
	}{
		"new installation":         {store.NewMemory(), nil, false, false},
		"switched on":              {store.NewMemory(), &yes, false, true},
		"upgrade, items exist":     {used, nil, false, true},
		"upgrade, configured":      {store.NewMemory(), nil, true, true},
		"switched off, items":      {used, &no, false, false},
		"switched off, with a ttl": {store.NewMemory(), &no, true, false},
	} {
		got, err := OptIn(ctx, c.st, c.setting, c.configured, model.KindGitRepository)
		if err != nil || got != c.want {
			t.Errorf("%s: %v %v, want %v", name, got, err, c.want)
		}
	}
	if on, err := OptIn(ctx, used, nil, false, model.KindCITrust); err != nil || on {
		t.Errorf("a GitRepository does not switch CI trust on: %v %v", on, err)
	}
}
