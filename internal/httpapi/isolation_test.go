package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/apikeys"
	"agent-sandbox/internal/bindings"
	"agent-sandbox/internal/ca"
	"agent-sandbox/internal/ciauth"
	"agent-sandbox/internal/credentials"
	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/policy"
	"agent-sandbox/internal/registrar"
)

// mark is in everything alice stores and in nothing bob sends: an answer to bob that has it
// leaked.
const mark = "only-alice-knows"

// attempt is one request of bob's at what is alice's, and the status it must get. {sb}, {run},
// {key}, {apply} and {blob} are alice's, {own} is bob's sandbox.
type attempt struct {
	path string
	body any
	want int
}

// attempts says for every route how another tenant tries it. A route that is not here fails
// the test: whoever adds one says how it keeps tenants apart.
var attempts = map[string][]attempt{
	"GET /v1/sandboxes":                               {{"/v1/sandboxes", nil, 200}, {"/v1/sandboxes?owner=alice", nil, 200}, {"/v1/sandboxes?tenant=alice", nil, 403}},
	"POST /v1/sandboxes":                              {{"/v1/sandboxes", map[string]any{"name": "x", "slug": "backend-dev", "owner": "bob", "tenant": "alice"}, 403}},
	"GET /v1/sandboxes/{id}":                          {{"/v1/sandboxes/{sb}", nil, 403}},
	"PATCH /v1/sandboxes/{id}":                        {{"/v1/sandboxes/{sb}", map[string]any{"name": "stolen"}, 403}},
	"DELETE /v1/sandboxes/{id}":                       {{"/v1/sandboxes/{sb}", nil, 403}},
	"POST /v1/sandboxes/{id}/sleep":                   {{"/v1/sandboxes/{sb}/sleep?force=true", nil, 403}},
	"POST /v1/sandboxes/{id}/wake":                    {{"/v1/sandboxes/{sb}/wake", nil, 403}},
	"POST /v1/sandboxes/{id}/touch":                   {{"/v1/sandboxes/{sb}/touch", nil, 403}},
	"GET /v1/sandboxes/{id}/runs":                     {{"/v1/sandboxes/{sb}/runs", nil, 403}},
	"POST /v1/sandboxes/{id}/runs":                    {{"/v1/sandboxes/{sb}/runs", map[string]any{"task": "x"}, 403}},
	"GET /v1/sandboxes/{id}/runs/{run}":               {{"/v1/sandboxes/{sb}/runs/{run}", nil, 403}, {"/v1/sandboxes/{own}/runs/{run}", nil, 404}},
	"POST /v1/sandboxes/{id}/runs/{run}/cancel":       {{"/v1/sandboxes/{sb}/runs/{run}/cancel", nil, 403}, {"/v1/sandboxes/{own}/runs/{run}/cancel", nil, 404}},
	"POST /v1/sandboxes/{id}/runs/{run}/input":        {{"/v1/sandboxes/{sb}/runs/{run}/input", map[string]any{"text": "x"}, 403}, {"/v1/sandboxes/{own}/runs/{run}/input", map[string]any{"text": "x"}, 404}},
	"POST /v1/sandboxes/{id}/runs/{run}/close":        {{"/v1/sandboxes/{sb}/runs/{run}/close", nil, 403}, {"/v1/sandboxes/{own}/runs/{run}/close", nil, 404}},
	"POST /v1/sandboxes/{id}/messages":                {{"/v1/sandboxes/{sb}/messages", map[string]any{"text": "x"}, 403}},
	"GET /v1/sandboxes/{id}/models":                   {{"/v1/sandboxes/{sb}/models", nil, 403}},
	"POST /v1/sandboxes/{id}/chats":                   {{"/v1/sandboxes/{sb}/chats", map[string]any{"title": "x"}, 403}},
	"GET /v1/sandboxes/{id}/chats":                    {{"/v1/sandboxes/{sb}/chats", nil, 403}},
	"GET /v1/chats":                                   {{"/v1/chats?tenant=alice", nil, 403}, {"/v1/chats?owner=alice", nil, 200}},
	"PATCH /v1/sandboxes/{id}/chats/{chat}":           {{"/v1/sandboxes/{sb}/chats/main", map[string]any{"title": "x"}, 403}},
	"GET /v1/sandboxes/{id}/services":                 {{"/v1/sandboxes/{sb}/services", nil, 403}, {"/v1/sandboxes/{own}/services", nil, 200}},
	"GET /v1/sandboxes/{id}/services/{name}":          {{"/v1/sandboxes/{sb}/services/web", nil, 403}, {"/v1/sandboxes/{own}/services/web", nil, 404}},
	"PUT /v1/sandboxes/{id}/services/{name}":          {{"/v1/sandboxes/{sb}/services/web", map[string]any{"command": "x", "port": 3000}, 403}},
	"DELETE /v1/sandboxes/{id}/services/{name}":       {{"/v1/sandboxes/{sb}/services/web", nil, 403}, {"/v1/sandboxes/{own}/services/web", nil, 404}},
	"GET /v1/sandboxes/{id}/messages":                 {{"/v1/sandboxes/{sb}/messages", nil, 403}},
	"GET /v1/sandboxes/{id}/messages/stream":          {{"/v1/sandboxes/{sb}/messages/stream", nil, 403}},
	"GET /v1/sandboxes/{id}/messages/{message_id}":    {{"/v1/sandboxes/{sb}/messages/msg_1", nil, 403}, {"/v1/sandboxes/{own}/messages/msg_1", nil, 404}},
	"DELETE /v1/sandboxes/{id}/messages/{message_id}": {{"/v1/sandboxes/{sb}/messages/msg_1", nil, 403}, {"/v1/sandboxes/{own}/messages/msg_1", nil, 404}},
	"POST /v1/sandboxes/{id}/messages/close":          {{"/v1/sandboxes/{sb}/messages/close", nil, 403}},
	"POST /v1/sandboxes/{id}/requests/{request_id}":   {{"/v1/sandboxes/{sb}/requests/r1", map[string]any{"option_id": "allow"}, 403}},
	"GET /v1/sandboxes/{id}/files":                    {{"/v1/sandboxes/{sb}/files", nil, 403}},
	"GET /v1/sandboxes/{id}/files/content":            {{"/v1/sandboxes/{sb}/files/content?path=a", nil, 403}},
	"PUT /v1/sandboxes/{id}/files/content":            {{"/v1/sandboxes/{sb}/files/content?path=a", "x", 403}},
	"GET /v1/sandboxes/{id}/events":                   {{"/v1/sandboxes/{sb}/events?stream=false", nil, 403}, {"/v1/sandboxes/{sb}/events", nil, 403}, {"/v1/sandboxes/{own}/events?stream=false&run={run}", nil, 200}},
	"PUT /v1/sandboxes/{id}/preview":                  {{"/v1/sandboxes/{sb}/preview", map[string]any{"port": 22, "access": "link"}, 403}},
	"POST /v1/sandboxes/{id}/preview/ticket":          {{"/v1/sandboxes/{sb}/preview/ticket", map[string]any{"user": "bob"}, 403}},
	"GET /v1/usage":                                   {{"/v1/usage?tenant=alice", nil, 403}, {"/v1/usage?sandbox={sb}&group_by=run", nil, 200}, {"/v1/usage?run={run}&group_by=tenant", nil, 200}},
	"GET /v1/trace":                                   {{"/v1/trace?tenant=alice", nil, 403}, {"/v1/trace?type=all&sandbox={sb}", nil, 200}, {"/v1/trace?type=all&run={run}", nil, 200}},
	"POST /v1/rollouts":                               {{"/v1/rollouts", map[string]any{"version": "stable", "sandbox": "{sb}"}, 403}, {"/v1/rollouts", map[string]any{"version": "stable", "all": true}, 200}},
	"GET /v1/credentials":                             {{"/v1/credentials", nil, 200}, {"/v1/credentials?tenant=alice", nil, 403}},
	"GET /v1/credentials/{name}":                      {{"/v1/credentials/tok", nil, 404}, {"/v1/credentials/tok?tenant=alice", nil, 403}},
	"PUT /v1/credentials/{name}":                      {{"/v1/credentials/tok?tenant=alice", map[string]any{"value": "x"}, 403}},
	"DELETE /v1/credentials/{name}":                   {{"/v1/credentials/tok", nil, 404}, {"/v1/credentials/tok?tenant=alice", nil, 403}},
	"GET /v1/oauth-credentials":                       {{"/v1/oauth-credentials", nil, 200}, {"/v1/oauth-credentials?tenant=alice", nil, 403}},
	"GET /v1/oauth-credentials/{name}":                {{"/v1/oauth-credentials/sub", nil, 404}, {"/v1/oauth-credentials/sub?tenant=alice", nil, 403}},
	"POST /v1/oauth-credentials/{name}/login":         {{"/v1/oauth-credentials/sub/login?tenant=alice", map[string]any{"provider": "chatgpt"}, 403}},
	"DELETE /v1/oauth-credentials/{name}":             {{"/v1/oauth-credentials/sub", nil, 404}, {"/v1/oauth-credentials/sub?tenant=alice", nil, 403}},
	"GET /v1/tenants/{tenant}/keys":                   {{"/v1/tenants/alice/keys", nil, 403}},
	"POST /v1/tenants/{tenant}/keys":                  {{"/v1/tenants/alice/keys", map[string]any{"name": "x"}, 403}},
	"GET /v1/tenants/{tenant}/keys/{id}":              {{"/v1/tenants/alice/keys/{key}", nil, 403}, {"/v1/tenants/bob/keys/{key}", nil, 404}},
	"POST /v1/tenants/{tenant}/keys/{id}/rotate":      {{"/v1/tenants/alice/keys/{key}/rotate", nil, 403}, {"/v1/tenants/bob/keys/{key}/rotate", nil, 404}},
	"DELETE /v1/tenants/{tenant}/keys/{id}":           {{"/v1/tenants/alice/keys/{key}", nil, 403}, {"/v1/tenants/bob/keys/{key}", nil, 404}},
	"GET /v1/tenants/{tenant}/settings":               {{"/v1/tenants/alice/settings", nil, 403}},
	"GET /v1/tenants/{tenant}/settings/revisions":     {{"/v1/tenants/alice/settings/revisions", nil, 403}},
	"PUT /v1/tenants/{tenant}/settings":               {{"/v1/tenants/alice/settings", `{"spec":{}}`, 403}},
	"DELETE /v1/tenants/{tenant}/settings":            {{"/v1/tenants/alice/settings", nil, 403}},
	"POST /v1/plan":                                   {{"/v1/plan", bundleFor("alice"), 200}, {"/v1/plan?tenant=alice", bundleFor(""), 403}},
	"POST /v1/apply":                                  {{"/v1/apply", bundleFor("alice"), 422}, {"/v1/apply?tenant=alice", bundleFor(""), 403}},
	"GET /v1/applies":                                 {{"/v1/applies", nil, 200}, {"/v1/applies?tenant=alice", nil, 403}},
	"GET /v1/applies/{id}":                            {{"/v1/applies/{apply}", nil, 404}},
	"POST /v1/applies/{id}/resume":                    {{"/v1/applies/{apply}/resume", nil, 404}},
	"GET /v1/drift":                                   {{"/v1/drift", nil, 200}, {"/v1/drift?tenant=alice", nil, 403}},
	"POST /v1/rollback":                               {{"/v1/rollback?tenant=alice", map[string]any{"apply": "{apply}"}, 403}, {"/v1/rollback", map[string]any{"apply": "{apply}"}, 404}},
	"POST /v1/gitrepos/{name}/check":                  {{"/v1/gitrepos/mine/check", nil, 404}, {"/v1/gitrepos/mine/check?tenant=alice", nil, 403}},
	"POST /v1/gitrepos/{name}/sync":                   {{"/v1/gitrepos/mine/sync", nil, 404}, {"/v1/gitrepos/mine/sync?tenant=alice", nil, 403}},
	"GET /v1/gitrepos/{name}/status":                  {{"/v1/gitrepos/mine/status", nil, 404}, {"/v1/gitrepos/mine/status?tenant=alice", nil, 403}},
	"GET /v1/policies":                                {{"/v1/policies", nil, 200}},
	"GET /v1/version":                                 {{"/v1/version", nil, 200}},
	"GET /v1/whoami":                                  {{"/v1/whoami", nil, 200}},
}

// common names no tenant's data: probes, the specification, and
// the two routes whose caller is proven by the body (a CI token, a webhook signature).
var common = []string{"GET /healthz", "GET /readyz", "GET /openapi.yaml", "GET /docs", "POST /v1/auth/ci", "POST /hooks/git/{tenant}/{name}"}

func init() {
	for _, kind := range []string{"agents", "environments", "connections", "bindings", "gitrepos", "citrusts"} {
		p := "/v1/" + kind
		attempts["GET "+p] = []attempt{{p, nil, 200}, {p + "?tenant=alice", nil, 403}}
		attempts["GET "+p+"/{name}"] = []attempt{{p + "/mine", nil, 404}, {p + "/mine?tenant=alice", nil, 403}}
		attempts["GET "+p+"/{name}/revisions"] = []attempt{{p + "/mine/revisions", nil, 404}, {p + "/mine/revisions?tenant=alice", nil, 403}}
		attempts["PUT "+p+"/{name}"] = []attempt{{p + "/mine?tenant=alice", `{"spec":{}}`, 403}}
		attempts["DELETE "+p+"/{name}"] = []attempt{{p + "/mine", nil, 404}, {p + "/mine?tenant=alice", nil, 403}}
	}
	attempts["DELETE /v1/sandboxes/{id}/chats/{chat}"] = []attempt{{"/v1/sandboxes/{sb}/chats/main", nil, 403}}
	attempts["DELETE /v1/sandboxes/{id}/chats/{chat}/messages"] = []attempt{{"/v1/sandboxes/{sb}/chats/main/messages", nil, 403}}
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		attempts[method+" /v1/sandboxes/{id}/services/{name}/proxy/{path...}"] = []attempt{{"/v1/sandboxes/{sb}/services/web/proxy/x", nil, 403}, {"/v1/sandboxes/{own}/services/web/proxy/x", nil, 404}}
	}
	attempts["GET /v1/sandboxes/{id}/ports"] = []attempt{{"/v1/sandboxes/{sb}/ports", nil, 403}}
	attempts["DELETE /v1/sandboxes/{id}/files"] = []attempt{{"/v1/sandboxes/{sb}/files?path=a", nil, 403}}
	attempts["POST /v1/sandboxes/{id}/files/move"] = []attempt{{"/v1/sandboxes/{sb}/files/move", `{"from":"a","to":"b"}`, 403}}
	for _, what := range []string{"status", "commits", "history?path=a", "content?path=a&rev=0123456", "diff"} {
		name, _, _ := strings.Cut(what, "?")
		attempts["GET /v1/sandboxes/{id}/git/"+name] = []attempt{{"/v1/sandboxes/{sb}/git/" + what, nil, 403}}
	}
	attempts["POST /v1/sandboxes/{id}/git/pull"] = []attempt{{"/v1/sandboxes/{sb}/git/pull", `{}`, 403}}
	// Bindings are the admin's to write: a tenant is refused before the name is looked at.
	attempts["DELETE /v1/bindings/{name}"] = []attempt{{"/v1/bindings/mine", nil, 403}, {"/v1/bindings/mine?tenant=alice", nil, 403}}
}

func bundleFor(tenant string) map[string]any {
	doc := map[string]any{"kind": "EnvironmentProfile", "name": "mine", "spec": map[string]any{"image": "stable"}}
	if tenant != "" {
		doc["tenant"] = tenant
	}
	return map[string]any{"documents": []any{doc}}
}

// Two tenants with keys of their own: bob tries every route at what is alice's. Each attempt
// gets the status the table names, no answer carries a word of hers, and everything she reads
// afterwards is what it was. The agent side is tried with the certificate of bob's sandbox.
func TestTenantsAreIsolatedOnEveryRoute(t *testing.T) {
	s, _, creds := gitStack(t)
	delete(s.orch.Cfg.Quotas, "bob") // newStack holds bob to one sandbox
	api := s.platform.URL
	idp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"device_auth_id":"d","user_code":"` + mark + `","interval":"5"}`))
	}))
	defer idp.Close()
	s.p.OAuth = credentials.NewOAuth(creds, s.orch.Store, map[string]credentials.OAuthProvider{"chatgpt": {
		DeviceStyle: credentials.DeviceStyleOpenAI, ClientID: "c", DeviceURL: idp.URL + "/usercode", PollURL: idp.URL + "/token",
		VerificationURL: "https://auth.example.com/device", TokenURL: idp.URL + "/oauth/token", RedirectURL: idp.URL + "/cb"}}, "test")
	// A policy of alice's own, named with the mark.
	pols := policy.FromPolicies(&policy.Policy{Slug: "backend-dev", Tenants: []string{"alice", "bob"}}, &policy.Policy{Slug: mark, Tenants: []string{"alice"}})
	pols.Strict = true
	s.p.Policies = pols
	s.orch.Policies.(*bindings.Guard).Set = pols
	s.orch.Cfg.EnvVersion = func(sb *model.Sandbox) string { return "env-" + sb.Slug }
	s.p.Keys = &apikeys.Service{Store: s.orch.Store}
	s.p.CIAuth = &ciauth.Service{Trusts: s.orch.Store, Keys: s.p.Keys, Uses: s.orch.Store}

	do := func(token, method, path string, body any, want int, out any) {
		t.Helper()
		resp, raw := call(t, method, api+path, token, body, nil)
		if resp.StatusCode != want {
			t.Fatalf("setup %s %s: %d %s", method, path, resp.StatusCode, raw)
		}
		if out != nil {
			if err := json.Unmarshal(raw, out); err != nil {
				t.Fatal(err)
			}
		}
	}
	var aliceKey, bobKey issuedKey
	do("t0k", "POST", "/v1/tenants/alice/keys", map[string]any{"name": mark}, 201, &aliceKey)
	do("t0k", "POST", "/v1/tenants/bob/keys", map[string]any{"name": "ci"}, 201, &bobKey)
	alice, bob := aliceKey.Secret, bobKey.Secret

	var sb, own model.Sandbox
	var run model.Run
	do(alice, "POST", "/v1/sandboxes", map[string]any{"name": "shop", "slug": "backend-dev", "owner": "alice", "repo": "https://git.example.com/" + mark}, 201, &sb)
	do(bob, "POST", "/v1/sandboxes", map[string]any{"name": "blog", "slug": "backend-dev", "owner": "bob"}, 201, &own)
	waitRunning(t, api, alice, sb.ID)
	waitRunning(t, api, bob, own.ID)
	do(alice, "PUT", "/v1/sandboxes/"+sb.ID+"/preview", map[string]any{"port": 3000, "access": "members"}, 200, nil)
	do(alice, "PUT", "/v1/sandboxes/"+sb.ID+"/services/web", map[string]any{"command": "echo " + mark, "port": 3000}, 201, nil)
	do(alice, "POST", "/v1/sandboxes/"+sb.ID+"/runs", map[string]any{"task": mark}, 202, &run)
	do(alice, "PUT", "/v1/credentials/tok", map[string]any{"value": mark}, 201, nil)
	do(alice, "POST", "/v1/oauth-credentials/sub/login", map[string]any{"provider": "chatgpt"}, 201, nil)
	for _, doc := range [][2]string{
		{"environments", `{"image":"stable"}`},
		{"agents", `{"policy":"backend-dev","environment":"mine"}`},
		{"connections", `{"type":"http","host":"api.github.com","headers":{"Authorization":"Bearer secret:tok"}}`},
		{"gitrepos", `{"url":"https://git.example.com/` + mark + `.git","ref":"main","paths":["a.yaml"],"credential":"tok"}`},
		{"citrusts", `{"issuer":"https://ci.example.com","audience":"x","claims":{"repository":"` + mark + `","ref":"refs/heads/main"}}`},
	} {
		do(alice, "PUT", "/v1/"+doc[0]+"/mine", `{"description":"`+mark+`","spec":`+doc[1]+`}`, 201, nil)
	}
	do("t0k", "PUT", "/v1/tenants/alice/settings", `{"description":"`+mark+`","spec":{"quota":{"max_sandboxes":7}}}`, 201, nil)
	var applied model.Apply
	b := bundleFor("")
	b["documents"].([]any)[0].(map[string]any)["name"] = "applied"
	b["documents"].([]any)[0].(map[string]any)["description"] = mark
	var planned struct {
		Plan string `json:"plan"`
	}
	do(alice, "POST", "/v1/plan", b, 200, &planned)
	b["plan"] = planned.Plan
	do(alice, "POST", "/v1/apply", b, 200, &applied)
	if applied.ID == "" || run.ID == "" {
		t.Fatalf("setup: apply %+v, run %+v", applied, run)
	}
	blob := orchestrator.FSBlobName(sb.ID)
	if err := s.orch.Store.PutBlob(t.Context(), blob, []byte(mark)); err != nil {
		t.Fatal(err)
	}

	names := strings.NewReplacer("{sb}", sb.ID, "{own}", own.ID, "{run}", run.ID, "{key}", aliceKey.ID, "{apply}", applied.ID, "{blob}", blob)
	state := func() string {
		var out strings.Builder
		for _, path := range []string{"/v1/policies", "/v1/sandboxes/{sb}/runs/{run}", "/v1/sandboxes/{sb}/messages", "/v1/sandboxes/{sb}/services/web", "/v1/sandboxes/{sb}/events?stream=false", "/v1/usage?group_by=run",
			"/v1/credentials", "/v1/oauth-credentials", "/v1/agents", "/v1/environments", "/v1/connections", "/v1/bindings", "/v1/gitrepos", "/v1/citrusts", "/v1/tenants/alice/settings", "/v1/applies"} {
			var v any
			do(alice, "GET", names.Replace(path), nil, 200, &v)
			if rep, ok := v.(map[string]any); ok && rep["rows"] != nil {
				v = rep["rows"] // the report's window and pod time move by themselves
			}
			raw, _ := json.Marshal(v)
			fmt.Fprintf(&out, "%s %s\n", path, raw)
		}
		cur, err := s.orch.Get(t.Context(), sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&out, "sandbox %s %s %d %+v %q\n", cur.Name, cur.Status, cur.Revision, cur.Preview, cur.DesiredVersion)
		keys, err := s.p.Keys.List(t.Context(), "alice")
		if err != nil || len(keys) != 1 || keys[0].RevokedAt != nil {
			t.Fatalf("alice's keys: %+v %v", keys, err)
		}
		return out.String()
	}
	before := state()
	if !strings.Contains(before, mark) {
		t.Fatalf("the mark is not in what alice reads: %s", before)
	}

	leaks := func(what string, resp *http.Response, raw []byte, sent string) {
		t.Helper()
		answer := string(raw) + fmt.Sprint(resp.Header)
		for _, hers := range []string{mark, sb.ID, run.ID, aliceKey.ID, applied.ID, "sk-alice", "op-secret"} {
			if strings.Contains(answer, hers) && !strings.Contains(sent, hers) {
				t.Errorf("%s tells bob %q: %s", what, hers, answer)
			}
		}
	}
	for _, route := range s.p.routes().patterns {
		tries, ok := attempts[route]
		if !ok && !slices.Contains(common, route) {
			t.Errorf("%s: say in attempts how another tenant is kept out", route)
		}
		method, _, _ := strings.Cut(route, " ")
		for _, a := range tries {
			body := a.body
			if body != nil {
				raw, isText := body.(string)
				if !isText {
					b, _ := json.Marshal(body)
					raw = string(b)
				}
				body = names.Replace(raw)
			}
			path := names.Replace(a.path)
			resp, raw := call(t, method, api+path, bob, body, nil)
			if resp.StatusCode != a.want {
				t.Errorf("%s %s as bob: %d %s, want %d", method, a.path, resp.StatusCode, raw, a.want)
			}
			leaks(method+" "+a.path, resp, raw, path+fmt.Sprint(body))
		}
	}

	// The same Idempotency-Key is another key for another tenant.
	idem := map[string]string{"Idempotency-Key": "k1"}
	mk := map[string]any{"name": "keyed", "slug": "backend-dev", "owner": "x"}
	_, raw1 := call(t, "POST", api+"/v1/sandboxes", alice, mk, idem)
	resp, raw2 := call(t, "POST", api+"/v1/sandboxes", bob, map[string]any{"name": "keyed2", "slug": "backend-dev", "owner": "x"}, idem)
	var k1, k2 model.Sandbox
	_ = json.Unmarshal(raw1, &k1)
	_ = json.Unmarshal(raw2, &k2)
	if resp.StatusCode != 201 || k1.ID == "" || k1.ID == k2.ID || k2.Tenant != "bob" {
		t.Errorf("one Idempotency-Key, two tenants: %s and %d %s", raw1, resp.StatusCode, raw2)
	}

	// The agent of bob's sandbox, at alice's run and files.
	gw := s.gateway.URL
	s.tokens["bob-pod"] = registrar.PodInfo{Name: "agent-b", SandboxID: own.ID, Slug: "backend-dev", Tenant: "bob"}
	_, csr, _ := ca.NewCSR("backend-dev")
	resp, raw := call(t, "POST", gw+"/bootstrap", "bob-pod", registrar.BootstrapRequest{CSR: string(csr)}, nil)
	var boot registrar.BootstrapResponse
	_ = json.Unmarshal(raw, &boot)
	block, _ := pem.Decode([]byte(boot.Cert))
	if resp.StatusCode != 200 || block == nil {
		t.Fatalf("bootstrap: %d %s", resp.StatusCode, raw)
	}
	cert := map[string]string{identity.HeaderCertDER: base64.StdEncoding.EncodeToString(block.Bytes),
		"X-Forwarded-Host": "api.anthropic.com", "X-Forwarded-Method": "POST", "X-Forwarded-Uri": "/v1/messages"}
	agent := map[string]attempt{
		"GET /agent/runs/next":                 {"/agent/runs/next?wait=10ms", nil, 204},
		"POST /agent/runs/{run}/events":        {"/agent/runs/{run}/events", "x\n", 404},
		"POST /agent/runs/{run}/partial":       {"/agent/runs/{run}/partial", `{"message_key":"a-1","kind":"message","offset":0,"text":"x"}`, 404},
		"GET /agent/runs/{run}/input":          {"/agent/runs/{run}/input?wait=10ms", nil, 404},
		"POST /agent/runs/{run}/finish":        {"/agent/runs/{run}/finish", `{"exit_code":0}`, 404},
		"POST /agent/fs/results":               {"/agent/fs/results", `{"request":"r1","ok":true,"blob":"{blob}"}`, 403},
		"GET /agent/services":                  {"/agent/services?wait=10ms", nil, 200},
		"POST /agent/runs/{run}/input/{event}": {"/agent/runs/{run}/input/1", `{"recalled":true}`, 404},
		"POST /agent/services/{name}/status":   {"/agent/services/web/status", `{"revision":1,"state":"failed"}`, 404},
		"GET /agent/blobs/{name...}":           {"/agent/blobs/{blob}", nil, 404},
		"GET /agent/erasures":                  {"/agent/erasures", nil, 200},
		"DELETE /agent/erasures/{erasure}":     {"/agent/erasures/1", nil, 204},
		// Allowed by the policy, and the only credential the operator holds is alice's.
		"GET /authz":  {"/authz", nil, 502},
		"POST /authz": {"/authz", nil, 502},
	}
	// Named by the certificate alone: nothing in the request can point at another sandbox.
	byCert := []string{"GET /healthz", "POST /bootstrap", "GET /crl.pem", "GET /agent/fs/requests", "POST /agent/blobs"}
	for _, route := range (&Gateway{Orch: s.orch, Registrar: s.reg}).routes().patterns {
		a, ok := agent[route]
		if !ok {
			if !slices.Contains(byCert, route) {
				t.Errorf("%s: say how another sandbox's certificate is kept out", route)
			}
			continue
		}
		method, _, _ := strings.Cut(route, " ")
		var body any
		sent := names.Replace(a.path)
		if a.body != nil {
			body = names.Replace(a.body.(string))
			sent += body.(string)
		}
		resp, raw := call(t, method, gw+names.Replace(a.path), "", body, cert)
		if resp.StatusCode != a.want {
			t.Errorf("%s with bob's certificate: %d %s, want %d", route, resp.StatusCode, raw, a.want)
		}
		leaks(route, resp, raw, sent)
	}

	after, was := strings.Split(state(), "\n"), strings.Split(before, "\n")
	for i := range was {
		if after[i] != was[i] {
			t.Errorf("alice's state changed: %s\nwas %s", after[i], was[i])
		}
	}
}
