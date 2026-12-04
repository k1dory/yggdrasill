package telemetry

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

// LogHandler wraps sandboxd's log handler:
//
//   - a record logged with the context of a span (InfoContext and friends) gets trace_id and
//     span_id, so a log line leads to its trace and a trace to its lines;
//   - a record at ERROR counts in sandboxd_errors_total under its "component" and "kind"
//     attributes (set on the call or on the logger), so no error is logged without being
//     counted. A missing component falls back on the logger's "log" name, a missing kind is
//     "unclassified"; values outside the fixed set are folded (Component, Kind), so a label
//     never takes free text.
type LogHandler struct {
	slog.Handler
	log, component, kind string // from WithAttrs, outside any group
	grouped              bool
}

// NewLogHandler wraps h.
func NewLogHandler(h slog.Handler) *LogHandler { return &LogHandler{Handler: h} }

func (h *LogHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		log, component, kind := h.log, h.component, h.kind
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "component":
				component = a.Value.String()
			case "kind":
				kind = a.Value.String()
			case "log":
				log = a.Value.String()
			}
			return true
		})
		if component == "" {
			component = componentOfLog[log]
		}
		ErrorsTotal.WithLabelValues(Component(component), Kind(kind)).Inc()
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r = r.Clone()
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h *LogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	n := *h
	n.Handler = h.Handler.WithAttrs(attrs)
	if !h.grouped {
		for _, a := range attrs {
			switch a.Key {
			case "log":
				n.log = a.Value.String()
			case "component":
				n.component = a.Value.String()
			case "kind":
				n.kind = a.Value.String()
			}
		}
	}
	return &n
}

func (h *LogHandler) WithGroup(name string) slog.Handler {
	n := *h
	n.Handler, n.grouped = h.Handler.WithGroup(name), true
	return &n
}

// Components are the values of the component label.
var Components = []string{"http", "store", "orchestrator", "kube", "gateway", "events", "idempotency",
	"registrar", "credentials", "ciauth", "gitsync", "apply", "config", "startup", "telemetry", "other"}

// componentOfLog maps the loggers' "log" names (cmd/sandboxd) to components.
var componentOfLog = map[string]string{
	"api": "http", "gateway-api": "http", "gateway": "gateway", "dns": "gateway", "egress": "gateway",
	"mcp": "gateway", "oauth": "credentials", "ci-auth": "ciauth",
}

// Component is c when it is one of Components, else "other".
func Component(c string) string {
	for _, k := range Components {
		if c == k {
			return c
		}
	}
	return "other"
}

// Kind is k when it is a short identifier (lowercase letters, digits, '_', at most 32
// bytes), "unclassified" when empty, else "invalid": a message or an error never becomes a
// label value.
func Kind(k string) string {
	if k == "" {
		return "unclassified"
	}
	if len(k) > 32 {
		return "invalid"
	}
	for i := 0; i < len(k); i++ {
		if c := k[i]; !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return "invalid"
		}
	}
	return k
}
