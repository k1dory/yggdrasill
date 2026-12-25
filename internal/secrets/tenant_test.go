package secrets

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// A tenant is one folder of the backend: it does not lead out of it, nor into another's.
func TestATenantIsOneFolder(t *testing.T) {
	dir := t.TempDir()
	for path, v := range map[string]string{"tenants/acme/key": "acme", "tenants/auth0|abc/key": "own", "secret/key": "outside"} {
		p := filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.EscapedPath())
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	vault, err := NewVault(VaultConfig{Addr: srv.URL, Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := (FileProvider{Dir: dir}).Get(t.Context(), "auth0|abc", "key"); err != nil || v != "own" {
		t.Errorf("%q %v", v, err)
	}
	for _, tenant := range []string{"../secret", "acme/", "acme/../acme", ".."} {
		if v, err := (FileProvider{Dir: dir}).Get(t.Context(), tenant, "key"); !errors.Is(err, ErrNotFound) {
			t.Errorf("file, %q: %q %v", tenant, v, err)
		}
		if _, err := vault.Get(t.Context(), tenant, "key"); !errors.Is(err, ErrNotFound) || len(asked) > 0 {
			t.Errorf("vault, %q: asked %v, %v", tenant, asked, err)
		}
	}
	for tenant, want := range map[string]string{"acme": "acme", "acme?x": "acme%3Fx", "acme#x": "acme%23x", "ac%6De": "ac%256De", "auth0|abc": "auth0%7Cabc"} {
		asked = nil
		_, _ = vault.Get(t.Context(), tenant, "key")
		if len(asked) == 0 || asked[0] != "/v1/secret/data/agent-sandbox/tenants/"+want {
			t.Errorf("vault, %q: asked %v", tenant, asked)
		}
	}
}
