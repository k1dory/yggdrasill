package telemetry

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// TracerName is the instrumentation scope of sandboxd's own spans.
const TracerName = "agent-sandbox/sandboxd"

// Tracer is sandboxd's tracer, from the global provider: a no-op until StartTracing installs
// a real one, so instrumented code costs next to nothing with tracing off.
func Tracer() trace.Tracer { return otel.Tracer(TracerName) }

// TracingConfig is the tracing: block of sandboxd.yaml (see internal/config).
type TracingConfig struct {
	// Endpoint is the OTLP collector URL (http://tempo:4318, http://collector:4317). Empty:
	// the exporter's own OTEL_EXPORTER_OTLP_(TRACES_)ENDPOINT, else its default (localhost).
	Endpoint string
	// Protocol is http (OTLP/HTTP protobuf) or grpc. Empty: OTEL_EXPORTER_OTLP_(TRACES_)PROTOCOL,
	// else http.
	Protocol string
	// SamplerRatio is the share of new traces kept, 0..1.
	SamplerRatio float64
	// SamplingKey keys the decision for traces that arrive from the wire (see Sampler). Empty:
	// a random key per process, so a trace that crosses replicas may be kept by one and not the
	// other; replicas that share a key decide alike.
	SamplingKey []byte
}

// Sampler keeps ratio of the traces that start here and follows the decision of a parent in
// this process. A parent from the wire (a client's or an agent's traceparent) does not decide:
// the caller is not trusted, and sampled=1 on every request would force every trace to be kept.
// Nor may its trace id decide as is: the SDK's ratio sampler compares the id's low bits with
// a threshold, and a caller who picks ids with those bits zero would have every request kept.
// The remote trace id is therefore sampled through HMAC-SHA256 with key: the decision is the
// same for every request of one trace (a run's calls all land in it or none do), and a caller
// without the key cannot choose ids that pass. An empty key gets a random one.
func Sampler(ratio float64, key []byte) sdktrace.Sampler {
	local := sdktrace.TraceIDRatioBased(ratio) // ids made here are random: nobody picks them
	if len(key) == 0 {
		key = make([]byte, 32)
		_, _ = rand.Read(key)
	}
	remote := keyedRatio{ratio: ratio, key: key}
	return sdktrace.ParentBased(local, sdktrace.WithRemoteParentSampled(remote), sdktrace.WithRemoteParentNotSampled(remote))
}

// keyedRatio keeps a trace when HMAC-SHA256(key, trace id), read as a 64-bit number, falls
// under ratio of the range.
type keyedRatio struct {
	ratio float64
	key   []byte
}

func (k keyedRatio) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	psc := trace.SpanContextFromContext(p.ParentContext)
	keep := k.ratio >= 1
	if !keep && k.ratio > 0 {
		m := hmac.New(sha256.New, k.key)
		m.Write(p.TraceID[:])
		v := binary.BigEndian.Uint64(m.Sum(nil)[:8])
		keep = float64(v) < k.ratio*float64(^uint64(0))
	}
	d := sdktrace.Drop
	if keep {
		d = sdktrace.RecordAndSample
	}
	return sdktrace.SamplingResult{Decision: d, Tracestate: psc.TraceState()}
}

func (k keyedRatio) Description() string { return fmt.Sprintf("KeyedTraceIDRatio{%g}", k.ratio) }

// Protocol resolves the exporter protocol: the configured one, else the standard environment
// variables, else http.
func Protocol(configured string) string {
	for _, p := range []string{configured, os.Getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"), os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL")} {
		switch {
		case p == "":
			continue
		case p == "grpc":
			return "grpc"
		case strings.HasPrefix(p, "http"): // http, http/protobuf
			return "http"
		}
	}
	return "http"
}

// HTTPTracesURL is the OTLP/HTTP URL spans are posted to: the configured one when it names a
// path, else the collector's standard /v1/traces under it. The exporter takes a URL as given
// and would post to "/" of a bare http://tempo:4318, which no collector answers.
func HTTPTracesURL(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil || strings.Trim(u.Path, "/") != "" {
		return endpoint
	}
	u.Path = "/v1/traces"
	return u.String()
}

// StartTracing installs the global tracer provider and the W3C propagators (traceparent and
// baggage) and returns the function that flushes and stops it.
func StartTracing(ctx context.Context, cfg TracingConfig, version string) (shutdown func(context.Context) error, err error) {
	var exp *otlptrace.Exporter
	switch Protocol(cfg.Protocol) {
	case "grpc":
		var opts []otlptracegrpc.Option
		if cfg.Endpoint != "" {
			opts = append(opts, otlptracegrpc.WithEndpointURL(cfg.Endpoint))
		}
		exp, err = otlptracegrpc.New(ctx, opts...)
	default:
		var opts []otlptracehttp.Option
		if cfg.Endpoint != "" {
			opts = append(opts, otlptracehttp.WithEndpointURL(HTTPTracesURL(cfg.Endpoint)))
		}
		exp, err = otlptracehttp.New(ctx, opts...)
	}
	if err != nil {
		return nil, fmt.Errorf("tracing exporter: %w", err)
	}
	res, err := Resource(ctx, version)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res), sdktrace.WithSampler(Sampler(cfg.SamplerRatio, cfg.SamplingKey)))
	// The SDK reports a failed export (collector down, a rejected batch) through otel.Handle,
	// whose default is log.Print: an INFO line that sandboxd_errors_total never sees. Spans
	// dropped on the floor are an error.
	otel.SetErrorHandler(otel.ErrorHandlerFunc(ExportError))
	Install(tp)
	return tp.Shutdown, nil
}

// Install makes tp the global tracer provider and sets the W3C propagators (tests install an
// in-memory one).
func Install(tp trace.TracerProvider) {
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
}

// Resource describes this process: service.name sandboxd, its version, and the pod it runs
// in when the downward API tells (POD_NAME, POD_NAMESPACE). OTEL_SERVICE_NAME and
// OTEL_RESOURCE_ATTRIBUTES override.
func Resource(ctx context.Context, version string) (*resource.Resource, error) {
	attrs := []attribute.KeyValue{attribute.String("service.name", "sandboxd"), attribute.String("service.version", version)}
	if pod := os.Getenv("POD_NAME"); pod != "" {
		attrs = append(attrs, attribute.String("k8s.pod.name", pod))
	} else if h, err := os.Hostname(); err == nil {
		attrs = append(attrs, attribute.String("host.name", h))
	}
	if ns := os.Getenv("POD_NAMESPACE"); ns != "" {
		attrs = append(attrs, attribute.String("k8s.namespace.name", ns))
	}
	res, err := resource.New(ctx, resource.WithAttributes(attrs...), resource.WithTelemetrySDK(), resource.WithFromEnv())
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, fmt.Errorf("tracing resource: %w", err)
	}
	return res, nil
}

// Transport wraps base (nil: http.DefaultTransport) with a client span per request made
// under a span of ours (a request, an orchestrator operation, a reconciler pass); a call from
// a background loop with no trace to join goes straight to base rather than start a trace of
// its own every few seconds.
//
// peer says who is called. A peer of ours (the Kubernetes API, Caddy) gets the full client
// span (otelhttp: the URL, the trace context sent on, so it can join). A third party (Git
// providers, IdPs, OAuth providers, Vault, Infisical, MCP upstreams) gets a span with the
// method, host and status only and no trace context: their URLs can carry what is not ours
// to export (a key in a query, a token in a path), and our trace ids are of no use to them.
func Transport(base http.RoundTripper, peer bool) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if t, ok := base.(*joinTransport); ok {
		base = t.base // wrapped once
	}
	var traced http.RoundTripper = &opaqueTransport{base: base}
	if peer {
		traced = otelhttp.NewTransport(base, otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return "HTTP " + Method(r.Method) }))
	}
	return &joinTransport{base: base, traced: traced}
}

type joinTransport struct{ base, traced http.RoundTripper }

func (t *joinTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if trace.SpanContextFromContext(r.Context()).IsValid() {
		return t.traced.RoundTrip(r)
	}
	return t.base.RoundTrip(r)
}

// opaqueTransport is the third-party client span: no URL, no headers, nothing sent on. It
// ends when the response headers arrive.
type opaqueTransport struct{ base http.RoundTripper }

func (t *opaqueTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	_, span := Tracer().Start(r.Context(), "HTTP "+Method(r.Method), trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("http.request.method", Method(r.Method)), attribute.String("server.address", r.URL.Hostname())))
	resp, err := t.base.RoundTrip(r)
	if err != nil {
		return resp, End(span, err)
	}
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if resp.StatusCode >= 400 { // client span: a 401, 403 or 429 from the upstream is a failed call
		span.SetStatus(codes.Error, resp.Status)
	}
	span.End()
	return resp, nil
}

// End ends span, recording err (nil: success) as its status. Returns err for the caller's return.
func End(span trace.Span, err error) error {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	return err
}

// ExportError is the OpenTelemetry error handler: an ERROR line under component telemetry,
// kind trace_export, so it is counted in sandboxd_errors_total like every other error.
func ExportError(err error) {
	slog.Error("tracing: spans not exported", "component", "telemetry", "kind", "trace_export", "err", err)
}
