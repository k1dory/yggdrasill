package httpapi

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"agent-sandbox/api"

	"gopkg.in/yaml.v3"
)

// The contract with every client is api/openapi.yaml. TestReviewEveryRouteIsInTheSpecAndBack
// holds the routes against it; this file holds the answers: every response any test of this
// package gets through call is looked up in the specification (checkAnswer), and must have a
// status the operation declares and a body its schema describes.

var contract = sync.OnceValue(func() map[string]any {
	var root map[string]any
	if err := yaml.Unmarshal(api.OpenAPI, &root); err != nil {
		panic(err)
	}
	return root
})

// deref follows a local $ref.
func deref(node any) map[string]any {
	m, _ := node.(map[string]any)
	ref, ok := m["$ref"].(string)
	if !ok {
		return m
	}
	var target any = contract()
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		target = target.(map[string]any)[part]
	}
	return deref(target)
}

// contractOp finds the operation a request belongs to: the path with the most literal segments.
func contractOp(method, path string) (name string, op map[string]any) {
	best := -1
	for tmpl, item := range contract()["paths"].(map[string]any) {
		o, ok := item.(map[string]any)[strings.ToLower(method)].(map[string]any)
		if !ok {
			continue
		}
		ts, ps := strings.Split(tmpl, "/"), strings.Split(path, "/")
		if tmpl == "/agent/blobs/{name}" && len(ps) > len(ts) { // {name...}: the rest of the path
			ps = append(ps[:len(ts)-1:len(ts)-1], strings.Join(ps[len(ts)-1:], "/"))
		}
		if len(ts) != len(ps) {
			continue
		}
		literal, match := 0, true
		for i := range ts {
			switch {
			case strings.HasPrefix(ts[i], "{"):
				match = match && ps[i] != ""
			case ts[i] == ps[i]:
				literal++
			default:
				match = false
			}
		}
		if match && literal > best {
			best, name, op = literal, method+" "+tmpl, o
		}
	}
	return name, op
}

// checkAnswer holds one response against the specification.
func checkAnswer(method, rawURL string, resp *http.Response, body []byte) []string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil
	}
	name, op := contractOp(method, u.EscapedPath())
	if op == nil || resp.StatusCode == http.StatusMethodNotAllowed {
		return nil // no such route: the router's own 404 and 405
	}
	responses := op["responses"].(map[string]any)
	status := strconv.Itoa(resp.StatusCode)
	declared, ok := responses[status]
	if !ok {
		if resp.StatusCode != http.StatusInternalServerError {
			return []string{fmt.Sprintf("%s answered %s, which openapi.yaml does not declare: %.200s", name, status, body)}
		}
		if declared, ok = responses["default"]; !ok {
			return []string{name + " answered 500 and declares no default"}
		}
	}
	headers, _ := deref(declared)["headers"].(map[string]any)
	for h := range resp.Header {
		// Not for API clients: the id every answer has, hints to browsers and proxies, and what
		// /authz hands the proxy to copy upstream.
		if slices.Contains([]string{"X-Request-Id", "X-Content-Type-Options", "X-Accel-Buffering"}, h) || strings.HasSuffix(name, " /authz") {
			continue
		}
		if _, ok := headers[h]; !ok && strings.HasPrefix(h, "X-") {
			return []string{fmt.Sprintf("%s %s sends the header %s, which openapi.yaml does not declare", name, status, h)}
		}
	}
	content, _ := deref(declared)["content"].(map[string]any)
	ct, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if content == nil {
		if len(body) > 0 && method != http.MethodHead {
			return []string{fmt.Sprintf("%s %s has a body openapi.yaml does not describe: %.200s", name, status, body)}
		}
		return nil
	}
	media, ok := content[ct].(map[string]any)
	if !ok {
		if _, any := content["*/*"]; any {
			return nil
		}
		return []string{fmt.Sprintf("%s %s is %q; openapi.yaml declares %v", name, status, ct, keysOf(content))}
	}
	if ct != "application/json" {
		return nil
	}
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return []string{fmt.Sprintf("%s %s is not JSON: %v", name, status, err)}
	}
	var bad []string
	for _, p := range schemaProblems(media["schema"], v, "") {
		bad = append(bad, name+" "+status+": "+p)
	}
	return bad
}

func keysOf(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// schemaProblems checks a JSON value against a schema of openapi.yaml: type, enum, required and,
// stricter than JSON Schema, no field the schema does not name (a client learns fields there).
func schemaProblems(schema, v any, at string) []string {
	sc := deref(schema)
	if sc == nil || v == nil && at != "" { // null: a Go nil the schema's prose covers
		return nil
	}
	if all, ok := sc["allOf"].([]any); ok {
		props, required := map[string]any{}, []any{}
		for _, part := range append(all, map[string]any{"properties": sc["properties"], "required": sc["required"]}) {
			p := deref(part)
			if pp, ok := p["properties"].(map[string]any); ok {
				for k, s := range pp {
					props[k] = s
				}
			}
			if rr, ok := p["required"].([]any); ok {
				required = append(required, rr...)
			}
		}
		sc = map[string]any{"type": "object", "properties": props, "required": required}
	}
	where := at
	if where == "" {
		where = "body"
	}
	var bad []string
	if want, ok := sc["type"].(string); ok && !isType(v, want) {
		return []string{fmt.Sprintf("%s is not %s: %.80v", where, want, v)}
	}
	if enum, ok := sc["enum"].([]any); ok && !slices.ContainsFunc(enum, func(e any) bool { return fmt.Sprint(e) == fmt.Sprint(v) }) {
		bad = append(bad, fmt.Sprintf("%s %q is not in the enum", where, v))
	}
	switch x := v.(type) {
	case []any:
		for _, e := range x {
			bad = append(bad, schemaProblems(sc["items"], e, at+"[]")...)
		}
	case map[string]any:
		props, _ := sc["properties"].(map[string]any)
		for k, e := range x {
			if s, ok := props[k]; ok {
				bad = append(bad, schemaProblems(s, e, strings.TrimPrefix(at+"."+k, "."))...)
			} else if extra, ok := sc["additionalProperties"]; ok {
				if s, ok := extra.(map[string]any); ok {
					bad = append(bad, schemaProblems(s, e, at+".*")...)
				}
			} else if props != nil {
				bad = append(bad, fmt.Sprintf("%s has field %q, which openapi.yaml does not name", where, k))
			}
		}
		required, _ := sc["required"].([]any)
		for _, k := range required {
			if _, ok := x[k.(string)]; !ok {
				bad = append(bad, fmt.Sprintf("%s lacks the required field %q", where, k))
			}
		}
	}
	return bad
}

func isType(v any, want string) bool {
	switch x := v.(type) {
	case string:
		return want == "string"
	case bool:
		return want == "boolean"
	case float64:
		return want == "number" || want == "integer" && x == math.Trunc(x)
	case []any:
		return want == "array"
	case map[string]any:
		return want == "object"
	}
	return true
}

// The check sees what it is for: an undeclared status, an unnamed field, an error without code.
func TestContractCheckFindsDivergence(t *testing.T) {
	answer := func(code int) *http.Response {
		return &http.Response{StatusCode: code, Header: http.Header{"Content-Type": {"application/json"}}}
	}
	for _, c := range []struct {
		method, path, body string
		code               int
		ok                 bool
	}{
		{"GET", "/v1/whoami", `{"tenant":"a","admin":false}`, 200, true},
		{"GET", "/v1/whoami", `{"tenant":"a","admin":false,"color":"red"}`, 200, false},
		{"GET", "/v1/whoami", `{"tenant":"a","admin":"no"}`, 200, false},
		{"GET", "/v1/whoami", `{"error":"x","code":"conflict"}`, 409, false},
		{"GET", "/v1/whoami", `{"error":"x","code":"unauthorized"}`, 401, true},
		{"GET", "/v1/whoami", `{"error":"x"}`, 401, false},
		{"GET", "/v1/whoami", `{"error":"x","code":"made_up"}`, 401, false},
	} {
		if bad := checkAnswer(c.method, "http://x"+c.path, answer(c.code), []byte(c.body)); (len(bad) == 0) != c.ok {
			t.Errorf("%s %d %s: %q, want ok=%v", c.path, c.code, c.body, bad, c.ok)
		}
	}
}
