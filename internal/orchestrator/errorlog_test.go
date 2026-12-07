package orchestrator

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/store"
	"agent-sandbox/internal/telemetry"
)

// A failure in the background (the reconciler cannot list the sandboxes) is an ERROR line
// with its error, component and kind, and counts in sandboxd_errors_total.
func TestBackgroundFailureIsACountedErrorLine(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(telemetry.NewLogHandler(slog.NewJSONHandler(&buf, nil)))
	st := &failingList{Store: store.NewMemory(), fail: true}
	o := New(st, NewFakeRuntime(), nil, events.New(), Config{PreviewDomain: "preview.test"}, log)
	counter := telemetry.ErrorsTotal.WithLabelValues("orchestrator", "reconcile")
	before := testutil.ToFloat64(counter)
	o.Reconcile(t.Context())
	if testutil.ToFloat64(counter)-before != 1 {
		t.Fatal("the failed pass is not counted in errors_total{component=orchestrator,kind=reconcile}")
	}
	var line map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		_ = json.Unmarshal([]byte(l), &line)
		if line["msg"] == "reconcile" {
			break
		}
	}
	if line["level"] != "ERROR" || line["err"] != "db down" || line["component"] != "orchestrator" || line["kind"] != "reconcile" {
		t.Fatalf("the reconcile failure line: %v", line)
	}
}
