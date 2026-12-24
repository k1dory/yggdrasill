package httpapi

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"agent-sandbox/internal/apikeys"
	"agent-sandbox/internal/app"
	"agent-sandbox/internal/secrets"
)

// With the integrations off every route of theirs answers 503 and names the setting, a bundle
// cannot bring their kinds in either, no worker starts, and the rest of the API works.
func TestIntegrationsSwitchedOff(t *testing.T) {
	s := newStack(t)
	services, err := app.Wire(context.Background(), app.Deps{Store: s.orch.Store, Policies: s.p.Policies, Secrets: secrets.Static{}, Orch: s.orch, GitSyncOff: true, CIAuthOff: true})
	if err != nil {
		t.Fatal(err)
	}
	services.Install(s.p)
	s.p.Keys = &apikeys.Service{Store: s.orch.Store}
	ctx, cancel := context.WithCancel(context.Background())
	services.Watch(ctx, nil)
	cancel()
	api := s.platform.URL
	repo := `{"spec":{"url":"https://git.example.com/acme/config.git","ref":"main","paths":["a.yaml"]}}`
	trust := `{"spec":{"issuer":"https://ci.example.com","audience":"x","claims":{"repository":"acme/config"}}}`
	for _, c := range []struct{ method, path, body, setting string }{
		{"GET", "/v1/gitrepos", "", "git_sync.enabled"},
		{"PUT", "/v1/gitrepos/config", repo, "git_sync.enabled"},
		{"POST", "/v1/gitrepos/config/check", "", "git_sync.enabled"},
		{"POST", "/v1/gitrepos/config/sync", "{}", "git_sync.enabled"},
		{"GET", "/v1/gitrepos/config/status", "", "git_sync.enabled"},
		{"POST", "/hooks/git/alice/config", "{}", "git_sync.enabled"},
		{"GET", "/v1/citrusts", "", "ci_auth.enabled"},
		{"PUT", "/v1/citrusts/prs", trust, "ci_auth.enabled"},
		{"POST", "/v1/auth/ci", `{"token":"x"}`, "ci_auth.enabled"},
	} {
		resp, body := call(t, c.method, api+c.path, "alice-tok", c.body, nil)
		if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), c.setting) {
			t.Errorf("%s %s: %d %s, want 503 naming %s", c.method, c.path, resp.StatusCode, body, c.setting)
		}
	}
	for kind, setting := range map[string]string{"GitRepository": "git_sync.enabled", "CITrust": "ci_auth.enabled"} {
		spec := map[string]any{"url": "https://git.example.com/acme/config.git", "ref": "main", "paths": []string{"a.yaml"}}
		if kind == "CITrust" {
			spec = map[string]any{"issuer": "https://ci.example.com", "audience": "x", "claims": map[string]string{"repository": "acme/config"}}
		}
		resp, body := call(t, "POST", api+"/v1/apply", "alice-tok", map[string]any{"documents": []any{map[string]any{"kind": kind, "name": "x", "spec": spec}}}, nil)
		if resp.StatusCode != http.StatusUnprocessableEntity || !strings.Contains(string(body), setting) {
			t.Errorf("apply of a %s: %d %s, want 422 naming %s", kind, resp.StatusCode, body, setting)
		}
	}
	if resp, body := call(t, "GET", api+"/v1/connections", "alice-tok", nil, nil); resp.StatusCode != 200 {
		t.Errorf("the rest of the catalogue: %d %s", resp.StatusCode, body)
	}
}
