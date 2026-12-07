package httpapi

import (
	"context"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"agent-sandbox/internal/telemetry"
)

// observed is how both listeners serve: a server span per request (W3C trace context in from
// the caller, named after the matched route), then the request log and the request metrics
// (logObserved), then next. The route is the mux pattern the request matches, never its
// path: paths carry tenant, sandbox and run ids, which must not become metric series or span
// names. server ("api", "gateway") tells the listeners apart in the metrics.
func observed(server string, mux *http.ServeMux, log *slog.Logger, next http.Handler) http.Handler {
	h := logObserved(log, func(r *http.Request, code int, took time.Duration) {
		route := telemetry.Route(mux, r)
		trace.SpanFromContext(r.Context()).SetAttributes(attribute.String("http.route", route))
		telemetry.ObserveHTTP(server, route, r.Method, code, took)
	}, next)
	// otelhttp writes the request's url.path and url.query onto the server span. A path or a
	// query can carry a credential (an MCP upstream addressed as /mcp/<key>, a ?token=), so the
	// instrumentation sees the request with its path replaced by the matched route and no
	// query; the handler below it gets the request as it came.
	restore := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o, ok := r.Context().Value(originalURLKey{}).(originalURL); ok {
			r.URL, r.RequestURI = o.url, o.requestURI
		}
		h.ServeHTTP(w, r)
	})
	traced := otelhttp.NewHandler(restore, server,
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return spanName(r) }),
		// The probes are counted, not traced: the kubelet asks every few seconds.
		otelhttp.WithFilter(func(r *http.Request) bool {
			route := routeOf(r)
			return route != "/healthz" && route != "/readyz"
		}),
		// The propagators are the global ones (telemetry.Install); with tracing off there are
		// none, and a caller's traceparent is not taken up.
	)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := telemetry.Route(mux, r) // matched on the real path, before it is hidden
		ctx := context.WithValue(r.Context(), originalURLKey{}, originalURL{url: r.URL, requestURI: r.RequestURI})
		ctx = context.WithValue(ctx, routeKey{}, route)
		red := r.WithContext(ctx)
		u := *r.URL
		u.Path, u.RawPath, u.RawQuery, u.ForceQuery, u.Fragment = redactedPath(route), "", "", false, ""
		red.URL, red.RequestURI = &u, u.Path
		traced.ServeHTTP(w, red)
	})
}

type originalURLKey struct{}

type originalURL struct {
	url        *url.URL
	requestURI string
}

type routeKey struct{}

// routeOf is the route matched in observed, carried on the request's context.
func routeOf(r *http.Request) string {
	if route, ok := r.Context().Value(routeKey{}).(string); ok {
		return route
	}
	return telemetry.Unmatched
}

// redactedPath is what a span may say the path was: the route's pattern path (its wildcards,
// never their values), "/" when nothing matched.
func redactedPath(route string) string {
	if route == telemetry.Unmatched {
		return "/"
	}
	if i := strings.IndexByte(route, '/'); i >= 0 { // "GET /v1/x/{id}" patterns carry a method
		route = route[i:]
	}
	if host, path, ok := strings.Cut(route, "/"); ok && host != "" { // "host/path" patterns
		return "/" + path
	}
	return route
}

// spanName is "METHOD route" (semantic conventions), the method alone when no route matched.
func spanName(r *http.Request) string {
	m := telemetry.Method(r.Method)
	if route := routeOf(r); route != telemetry.Unmatched {
		return m + " " + route
	}
	return m
}

// agentSpan puts the calling sandbox and, on a route about a run, the run's id on the request's
// span: the runner's calls about one run share its trace, and these attributes are how that
// trace is found from a run id.
func agentSpan(r *http.Request, sandboxID string) {
	if ids, ok := r.Context().Value(requestIDsKey{}).(*requestIDs); ok {
		ids.sandbox = sandboxID // the agent's certificate names it, not the path
	}
	span := trace.SpanFromContext(r.Context())
	span.SetAttributes(attribute.String("sandbox_id", sandboxID))
	if run := r.PathValue("run"); run != "" {
		span.SetAttributes(attribute.String("run_id", run))
	}
}

// requestIDs is what the request log line says the request was about. The gateway's agent
// routes name the sandbox through the caller's certificate (agentSpan); the platform's
// through the path.
type requestIDs struct{ sandbox string }

type requestIDsKey struct{}

// attrs are sandbox_id and run_id of r, once the mux has bound its path values.
func (ids *requestIDs) attrs(r *http.Request) []any {
	sb := ids.sandbox
	if sb == "" && strings.Contains(r.Pattern, "/v1/sandboxes/{id}") {
		sb = r.PathValue("id")
	}
	var out []any
	if sb != "" {
		out = append(out, "sandbox_id", sb)
	}
	if run := r.PathValue("run"); run != "" {
		out = append(out, "run_id", run)
	}
	return out
}
