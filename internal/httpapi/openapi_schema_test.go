package httpapi

import (
	"encoding/json"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// What the API answers with is these structs: every JSON field of one is in its schema, and the
// schema names no field the struct lacks.
func TestSchemasNameTheFieldsOfTheirStructs(t *testing.T) {
	schemas := contract()["components"].(map[string]any)["schemas"].(map[string]any)
	for name, v := range map[string]any{
		"Sandbox": model.Sandbox{}, "Run": model.Run{}, "Launch": model.Launch{}, "Event": model.Event{},
		"Message": model.Message{}, "MessageTurn": model.MessageTurn{}, "SentMessage": model.SentMessage{}, "Chat": model.Chat{}, "ChatState": model.ChatState{}, "ChatPage": ChatPage{}, "MessagePartial": model.MessagePartial{}, "Usage": model.Usage{}, "Egress": model.Egress{}, "Apply": model.Apply{},
		"CatalogItem": model.CatalogItem{}, "Source": model.Source{}, "GitSync": model.GitSync{}, "GitHook": model.GitHook{},
		"FSRequest": model.FSRequest{}, "FSResult": model.FSResult{}, "Service": model.Service{}, "Port": model.Port{}, "FSEntry": model.FSEntry{},
		"APIKey": model.APIKey{}, "Credential": model.Credential{}, "OAuthCredential": model.OAuthCredential{},
		"Error": ErrorBody{},
	} {
		props, _ := deref(schemas[name])["properties"].(map[string]any)
		inSpec, inCode := keysOf(props), jsonFields(reflect.TypeOf(v))
		for _, f := range inCode {
			if !slices.Contains(inSpec, f) {
				t.Errorf("%s: the API answers with %q, which openapi.yaml does not name", name, f)
			}
		}
		for _, f := range inSpec {
			if !slices.Contains(inCode, f) {
				t.Errorf("%s: openapi.yaml promises %q, which the API never sends", name, f)
			}
		}
	}
}

func jsonFields(typ reflect.Type) []string {
	var out []string
	for i := range typ.NumField() {
		f := typ.Field(i)
		tag, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		switch {
		case f.Anonymous && tag == "":
			e := f.Type
			if e.Kind() == reflect.Pointer {
				e = e.Elem()
			}
			out = append(out, jsonFields(e)...)
		case tag != "-" && f.IsExported():
			if tag == "" {
				tag = f.Name
			}
			out = append(out, tag)
		}
	}
	return out
}

// Every operation of the API says what every caller can meet: no token (401), the rate limit
// (429), a failure inside (default); a route of one sandbox also another tenant's (403) and none
// (404); a JSON body one that is malformed (400) or too large (413). Error answers are the
// envelope everywhere.
func TestEveryOperationDeclaresItsErrors(t *testing.T) {
	for path, item := range contract()["paths"].(map[string]any) {
		for method, o := range item.(map[string]any) {
			op, ok := o.(map[string]any)
			if !ok || method == "parameters" {
				continue
			}
			responses := op["responses"].(map[string]any)
			var want []string
			if strings.HasPrefix(path, "/v1/") && op["security"] == nil {
				want = append(want, "401", "429", "default")
			}
			if strings.HasPrefix(path, "/v1/sandboxes/{id}") {
				want = append(want, "403", "404")
			}
			if strings.HasPrefix(path, "/v1/") && op["requestBody"] != nil {
				want = append(want, "413")
			}
			name := strings.ToUpper(method) + " " + path
			for _, code := range want {
				if responses[code] == nil {
					t.Errorf("%s does not declare %s", name, code)
				}
			}
			for code, r := range responses {
				if code != "default" && code < "400" || path == "/authz" {
					continue
				}
				content, _ := deref(r)["content"].(map[string]any)
				js, _ := content["application/json"].(map[string]any)
				required, _ := deref(js["schema"])["required"].([]any)
				if !slices.Contains(required, any("error")) || !slices.Contains(required, any("code")) {
					t.Errorf("%s %s is not the error envelope", name, code)
				}
			}
		}
	}
}

// The readiness probe is public: it says the store is gone in the envelope, not where it lives.
func TestUnreadyIsTheEnvelopeWithoutTheStoresAddress(t *testing.T) {
	s := newStack(t)
	s.orch.Store = &unreachableStore{Store: s.orch.Store, down: true}
	resp, body := call(t, "GET", s.platform.URL+"/readyz", "", nil, nil)
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), `"code":"unavailable"`) || strings.Contains(string(body), "dial tcp") {
		t.Fatalf("unready: %d %s", resp.StatusCode, body)
	}
}

// A malformed ?wake= is a 400 for the file routes too, not the default taken in silence.
func TestFileRoutesRefuseMalformedWake(t *testing.T) {
	s := newStack(t)
	_, body := call(t, "POST", s.platform.URL+"/v1/sandboxes", "t0k", map[string]any{"name": "w", "slug": "backend-dev", "owner": "ann"}, nil)
	var sb model.Sandbox
	if err := json.Unmarshal(body, &sb); err != nil || sb.ID == "" {
		t.Fatalf("create: %v %s", err, body)
	}
	for _, method := range []string{"GET", "PUT"} {
		resp, body := call(t, method, s.platform.URL+"/v1/sandboxes/"+sb.ID+"/files/content?path=a.txt&wake=perhaps", "t0k", nil, nil)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s ?wake=perhaps: %d %s", method, resp.StatusCode, body)
		}
	}
}
