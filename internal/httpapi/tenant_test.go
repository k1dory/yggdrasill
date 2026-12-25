package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"agent-sandbox/internal/apikeys"
)

// A tenant that cannot be one is refused where it enters, with the reason and not at the start of a pod.
func TestATenantIsCheckedWhereItEnters(t *testing.T) {
	s := newStack(t)
	long, over := strings.Repeat("a1", 32), strings.Repeat("a", 256)
	s.p.Keys = &apikeys.Service{Store: s.orch.Store}
	s.p.Tenants = map[string]string{"tok-long": long, "tok-bar": "auth0|abc", "tok-over": over, "tok-slash": "acme/"}
	refused := func(what string, resp *http.Response, body []byte, status int, code string) {
		t.Helper()
		var e ErrorBody
		_ = json.Unmarshal(body, &e)
		if resp.StatusCode != status || e.Code != code || e.Error == "" || e.RequestID == "" || strings.Contains(e.Error, over) {
			t.Errorf("%s: %d %s", what, resp.StatusCode, body)
		}
	}
	api := s.platform.URL + "/v1"
	for tok, tenant := range map[string]string{"tok-long": long, "tok-bar": "auth0|abc"} {
		resp, body := call(t, "POST", api+"/sandboxes", tok, map[string]any{"name": "p", "slug": "backend-dev", "owner": "o"}, nil)
		var sb struct{ Tenant string }
		if _ = json.Unmarshal(body, &sb); resp.StatusCode != 201 && resp.StatusCode != 202 || sb.Tenant != tenant {
			t.Errorf("%s: %d %s", tok, resp.StatusCode, body)
		}
	}
	for _, tok := range []string{"tok-over", "tok-slash"} {
		resp, body := call(t, "GET", api+"/sandboxes", tok, nil, nil)
		refused(tok, resp, body, 403, CodeForbidden)
	}
	for what, req := range map[string]map[string]any{
		"a long tenant":     {"name": "p", "slug": "backend-dev", "owner": "o", "tenant": over},
		"the owner as one":  {"name": "p", "slug": "backend-dev", "owner": "a/b"},
		"a long owner":      {"name": "p", "slug": "backend-dev", "owner": strings.Repeat("o", 1025), "tenant": "acme"},
		"a slug, no label":  {"name": "p", "slug": "backend-dev-", "owner": "o", "tenant": "acme"},
		"an unseen in it":   {"name": "p", "slug": "backend-dev", "owner": "o", "tenant": "ac\u200bme"},
		"a path of another": {"name": "p", "slug": "backend-dev", "owner": "o", "tenant": ".."},
	} {
		resp, body := call(t, "POST", api+"/sandboxes", "t0k", req, nil)
		refused(what, resp, body, 400, CodeBadRequest)
	}
	resp, body := call(t, "POST", api+"/tenants/"+over+"/keys", "t0k", map[string]any{"name": "ci"}, nil)
	refused("a key", resp, body, 400, CodeBadRequest)
	resp, body = call(t, "POST", api+"/tenants/auth0%7Cabc/keys", "t0k", map[string]any{"name": "ci"}, nil)
	if resp.StatusCode != 201 {
		t.Errorf("a key of auth0|abc: %d %s", resp.StatusCode, body)
	}
	if _, _, err := s.p.Keys.Create(t.Context(), "a/b", "ci", 0, "x"); err == nil {
		t.Error("a key of a/b is issued")
	}
	if resp, body = call(t, "GET", api+"/tenants/"+over+"/keys", "t0k", nil, nil); resp.StatusCode != 200 {
		t.Errorf("the admin cannot look at what is there: %d %s", resp.StatusCode, body)
	}
}
