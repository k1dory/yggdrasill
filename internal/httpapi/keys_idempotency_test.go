package httpapi

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"agent-sandbox/internal/apikeys"
	"agent-sandbox/internal/app"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/policy"
	"agent-sandbox/internal/secrets"
)

// Issuing a key under an Idempotency-Key issues one: a repeat, concurrent or later, is a 409
// that names the key and never shows or stores its secret. The key works; another tenant and
// another header value get keys of their own; without the header every call issues one.
func TestIssuingAKeyIsIdempotentWithoutStoringTheSecret(t *testing.T) {
	s := newStack(t)
	s.p.Keys = &apikeys.Service{Store: s.orch.Store}
	api := s.platform.URL
	issue := func(token, tenant, idem string) (int, string, issuedKey, ErrorBody) {
		h := map[string]string{}
		if idem != "" {
			h["Idempotency-Key"] = idem
		}
		resp, body := call(t, "POST", api+"/v1/tenants/"+tenant+"/keys", token, map[string]any{"name": "ci"}, h)
		var k issuedKey
		var e ErrorBody
		_ = json.Unmarshal(body, &k)
		_ = json.Unmarshal(body, &e)
		return resp.StatusCode, string(body), k, e
	}
	var mu sync.Mutex
	var first issuedKey
	var refused []ErrorBody
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			code, body, k, e := issue("alice-tok", "alice", "pipeline-1")
			mu.Lock()
			defer mu.Unlock()
			switch {
			case code == http.StatusCreated && first.ID == "":
				first = k
			case code == http.StatusConflict:
				refused = append(refused, e)
			default:
				t.Errorf("issue: %d %s", code, body)
			}
		})
	}
	wg.Wait()
	if first.ID == "" || len(refused) != 7 {
		t.Fatalf("one of 8 is issued: %+v, %d refused", first, len(refused))
	}
	for _, e := range refused {
		if e.KeyID != first.ID || e.Code != CodeConflict || strings.Contains(e.Error, "sbk_") {
			t.Errorf("refusal: %+v, want key_id %s", e, first.ID)
		}
	}
	if resp, body := call(t, "GET", api+"/v1/whoami", first.Secret, nil, nil); resp.StatusCode != 200 || !strings.Contains(string(body), `"tenant":"alice"`) {
		t.Fatalf("the issued key: %d %s", resp.StatusCode, body)
	}
	if resp, _ := call(t, "DELETE", api+"/v1/tenants/alice/keys/"+first.ID, "alice-tok", nil, nil); resp.StatusCode != 204 {
		t.Fatalf("revoke: %d", resp.StatusCode)
	}
	if code, body, _, e := issue("alice-tok", "alice", "pipeline-1"); code != 409 || e.KeyID != first.ID {
		t.Errorf("repeat after the revocation: %d %s", code, body)
	}
	seen := []string{first.ID}
	for _, c := range [][3]string{{"bob-tok", "bob", "pipeline-1"}, {"alice-tok", "alice", "pipeline-2"}, {"alice-tok", "alice", ""}, {"alice-tok", "alice", ""}} {
		code, body, k, _ := issue(c[0], c[1], c[2])
		if code != 201 || slices.Contains(seen, k.ID) {
			t.Errorf("%v: %d %s", c, code, body)
		}
		seen = append(seen, k.ID)
	}
	if code, body, _, _ := issue("alice-tok", "alice", strings.Repeat("x", 201)); code != 400 {
		t.Errorf("a header over the limit: %d %s", code, body)
	}
}

// A tenant is told the policies it may create a sandbox with, granted by the repository or by
// a binding, and creates one with each; the admin is told every one.
func TestPolicyNamesAreTheCallersOwn(t *testing.T) {
	s := newStack(t)
	pols := policy.FromPolicies(&policy.Policy{Slug: "open"}, &policy.Policy{Slug: "hers", Tenants: []string{"alice"}}, &policy.Policy{Slug: "lent", Tenants: []string{"alice"}})
	s.p.Policies = pols
	services, err := app.Wire(t.Context(), app.Deps{Store: s.orch.Store, Policies: pols, Secrets: secrets.Static{}, Orch: s.orch})
	if err != nil {
		t.Fatal(err)
	}
	services.Install(s.p)
	s.orch.Cfg.EnvVersion = func(sb *model.Sandbox) string { return "env-" + sb.Slug }
	delete(s.orch.Cfg.Quotas, "bob")
	api := s.platform.URL
	names := func(token string) []string {
		_, body := call(t, "GET", api+"/v1/policies", token, nil, nil)
		var out []string
		_ = json.Unmarshal(body, &out)
		_, body = call(t, "GET", api+"/v1/version", token, nil, nil)
		var v struct {
			Env map[string]string `json:"env"`
		}
		_ = json.Unmarshal(body, &v)
		if len(v.Env) != len(out) {
			t.Errorf("/v1/version names %v, /v1/policies %v", v.Env, out)
		}
		slices.Sort(out)
		return out
	}
	if got := names("bob-tok"); !slices.Equal(got, []string{"open"}) {
		t.Errorf("bob sees %v", got)
	}
	if resp, body := call(t, "PUT", api+"/v1/bindings/lent?tenant=bob", "t0k", `{"spec":{}}`, nil); resp.StatusCode != 201 {
		t.Fatalf("bind: %d %s", resp.StatusCode, body)
	}
	got := names("bob-tok")
	if !slices.Equal(got, []string{"lent", "open"}) {
		t.Errorf("bob with a binding sees %v", got)
	}
	for _, slug := range got {
		if resp, body := call(t, "POST", api+"/v1/sandboxes", "bob-tok", map[string]any{"name": slug, "slug": slug, "owner": "bob"}, nil); resp.StatusCode != 201 {
			t.Errorf("create with %s: %d %s", slug, resp.StatusCode, body)
		}
	}
	if got := names("t0k"); !slices.Equal(got, []string{"hers", "lent", "open"}) {
		t.Errorf("the admin sees %v", got)
	}
}
