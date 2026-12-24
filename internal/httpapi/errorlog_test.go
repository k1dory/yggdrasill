package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"agent-sandbox/internal/telemetry"
)

// lines decodes a JSON log.
func lines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

// A 5xx is an ERROR line with the request id, the sandbox and run the path names, its
// component and kind, the inner error when the handler gave one, and it is counted in
// sandboxd_errors_total; a 4xx stays INFO and is not counted.
func TestServerErrorsAreErrorLinesWithTheirIDs(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(telemetry.NewLogHandler(slog.NewJSONHandler(&buf, nil)))
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes/{id}/runs/{run}/input", func(w http.ResponseWriter, r *http.Request) {
		writeErr(w, http.StatusInternalServerError, errors.New("store: conn reset"))
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	mux.HandleFunc("GET /v1/tenants/{tenant}/keys/{id}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) })
	srv := httptest.NewServer(observed("api", mux, log, mux))
	defer srv.Close()
	internal := telemetry.ErrorsTotal.WithLabelValues("http", "internal")
	status := telemetry.ErrorsTotal.WithLabelValues("http", "status_5xx")
	bi, bs := testutil.ToFloat64(internal), testutil.ToFloat64(status)

	rawCall(t, "POST", srv.URL+"/v1/sandboxes/sb_e1/runs/run_e1/input", "", nil, map[string]string{"X-Request-Id": "req-e1"})
	rawCall(t, "GET", srv.URL+"/v1/sandboxes/sb_e2", "", nil, map[string]string{"X-Request-Id": "req-e2"})
	rawCall(t, "GET", srv.URL+"/v1/tenants/acme/keys/key_1", "", nil, map[string]string{"X-Request-Id": "req-e3"})
	rawCall(t, "GET", srv.URL+"/v1/sandboxes", "", nil, map[string]string{"X-Request-Id": "req-e4"})

	got := lines(t, &buf)
	if len(got) != 4 {
		t.Fatalf("lines: %v", got)
	}
	want := []map[string]any{
		{"level": "ERROR", "request_id": "req-e1", "sandbox_id": "sb_e1", "run_id": "run_e1", "component": "http", "kind": "internal", "err": "store: conn reset"},
		{"level": "ERROR", "request_id": "req-e2", "sandbox_id": "sb_e2", "component": "http", "kind": "status_5xx"},
		{"level": "ERROR", "request_id": "req-e3", "component": "http", "kind": "status_5xx"},
		{"level": "INFO", "request_id": "req-e4"},
	}
	for i, w := range want {
		for k, v := range w {
			if got[i][k] != v {
				t.Errorf("line %d: %s = %v, want %v (%v)", i, k, got[i][k], v, got[i])
			}
		}
	}
	if _, ok := got[2]["sandbox_id"]; ok {
		t.Errorf("a key id was logged as sandbox_id: %v", got[2])
	}
	if _, ok := got[3]["kind"]; ok {
		t.Errorf("a 404 carries an error kind: %v", got[3])
	}
	if testutil.ToFloat64(internal)-bi != 1 || testutil.ToFloat64(status)-bs != 2 {
		t.Fatalf("errors_total: internal +%v (want 1), status_5xx +%v (want 2)", testutil.ToFloat64(internal)-bi, testutil.ToFloat64(status)-bs)
	}
}

// On the gateway the sandbox comes from the agent's certificate, not the path: a failed agent
// call names the sandbox and the run.
func TestAgentCallErrorNamesItsSandbox(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(telemetry.NewLogHandler(slog.NewJSONHandler(&buf, nil))))
	defer slog.SetDefault(prev)
	p := newRound2Pod(t) // the gateway logs through slog.Default (no Log of its own)
	if code, _ := p.next(t); code != 200 {
		t.Fatalf("next: %d", code)
	}
	p.st.loseAck.Store(1) // the committed batch answers with an error: a 5xx
	if code, _ := p.post(t, "b-err", "line\n", "X-Request-Id", "req-agent-1"); code < 500 {
		t.Fatalf("events with a lost acknowledgement: %d", code)
	}
	for _, l := range lines(t, &buf) {
		if l["request_id"] == "req-agent-1" {
			if l["level"] != "ERROR" || l["sandbox_id"] != p.sb.ID || l["run_id"] != p.runID || l["component"] != "http" || (l["kind"] != "internal" && l["kind"] != "status_5xx") {
				t.Fatalf("the agent call's error line: %v", l)
			}
			return
		}
	}
	t.Fatalf("no line for the agent call: %s", buf.String())
}
