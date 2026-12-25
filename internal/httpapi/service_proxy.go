package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

// The bounds of one request to a service.
const (
	maxServiceRequest  = 1 << 20
	maxServiceResponse = 25 << 20
	serviceTimeout     = 60 * time.Second
)

// serviceBodyTimeout is how long the body of a request may take to arrive.
var serviceBodyTimeout = serviceTimeout

// serviceAnswer marks an answer of the service itself: without it the API answers.
const serviceAnswer = "X-Service-Response"

var (
	errServiceAnswer = errors.New("the service's answer is over 25 MiB")
	// No proxy of the environment, no compression of its own: what the service says goes through.
	serviceTransport = &http.Transport{
		DialContext:        (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:       64,
		IdleConnTimeout:    30 * time.Second,
		DisableCompression: true,
	}
)

func (p *Platform) serviceProxyRoutes(mux *routeMux) {
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} { // GET is HEAD too
		mux.HandleFunc(method+" /v1/sandboxes/{id}/services/{name}/proxy/{path...}", p.auth(p.proxyService))
	}
	mux.HandleFunc("GET /v1/sandboxes/{id}/ports", p.auth(p.listPorts))
}

// runningService is the service of the request in its running sandbox; else it answers.
func (p *Platform) runningService(w http.ResponseWriter, r *http.Request) (*model.Sandbox, *model.Service, bool) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return nil, nil, false
	}
	s, err := p.Orch.Store.GetService(r.Context(), sb.ID, r.PathValue("name"))
	if err == nil && (sb.Status != model.StatusRunning || sb.IP == "") {
		err = fmt.Errorf("%w: it is %s", orchestrator.ErrNotRunning, sb.Status)
	}
	if err != nil {
		writeServiceErr(w, err)
		return nil, nil, false
	}
	return sb, s, true
}

// proxyService passes a request to a declared service of the sandbox. It is the way to a service that
// no preview may show: only the API's callers get here. What they show the API is not the service's to
// see, and what the service answers may not act on the API's address.
func (p *Platform) proxyService(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := p.runningService(w, r); !ok {
		return
	}
	if r.Header.Get("Upgrade") != "" {
		writeErr(w, http.StatusBadRequest, errors.New("a service is reached with plain HTTP requests only: no WebSocket"))
		return
	}
	// Whole before the service sees any of it: once an answer begins, the server reads no more of the
	// request, and a service may answer while it still reads.
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(serviceBodyTimeout))
	body, err := readBody(w, r, maxServiceRequest)
	_ = rc.SetReadDeadline(time.Time{})
	if errors.Is(err, os.ErrDeadlineExceeded) {
		writeErrWith(w, http.StatusRequestTimeout, ErrorBody{Code: CodeTimeout}, errors.New("the request's body did not arrive in time"))
		return
	}
	if err != nil {
		writeBodyErr(w, err)
		return
	}
	// Asked again: while the body came the sandbox may have gone to sleep, and its address to the pod
	// of another one.
	sb, s, ok := p.runningService(w, r)
	if !ok {
		return
	}
	p.Orch.Touch(r.Context(), sb.ID)

	// The path as it was sent, encoding and all: /v1/sandboxes/{id}/services/{name}/proxy/{path}.
	escaped := "/" + strings.SplitN(r.URL.EscapedPath(), "/", 8)[7]
	target := &url.URL{Scheme: "http", Host: net.JoinHostPort(sb.IP, strconv.Itoa(s.Port)), RawPath: escaped, RawQuery: r.URL.RawQuery}
	if target.Path, err = url.PathUnescape(escaped); err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("malformed path"))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), serviceTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	r.Body, r.ContentLength, r.TransferEncoding = http.NoBody, int64(len(body)), nil
	if len(body) > 0 {
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	(&httputil.ReverseProxy{
		Transport: serviceTransport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL, pr.Out.Host = target, target.Host // a dev server refuses host names it does not know
			for _, h := range []string{"Authorization", "Cookie"} {
				pr.Out.Header.Del(h)
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.ContentLength > maxServiceResponse && r.Method != http.MethodHead {
				return errServiceAnswer
			}
			resp.Body = &boundedBody{ReadCloser: resp.Body, left: maxServiceResponse}
			for _, h := range []string{"Set-Cookie", "Clear-Site-Data", "Strict-Transport-Security", "Alt-Svc", "Service-Worker-Allowed", "X-Request-Id"} {
				resp.Header.Del(h)
			}
			// A page of the service opened from the API's address runs as nobody's.
			resp.Header.Add("Content-Security-Policy", "sandbox")
			resp.Header.Set("X-Content-Type-Options", "nosniff")
			resp.Header.Set(serviceAnswer, "1")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			switch {
			case errors.Is(err, errServiceAnswer):
				writeErrWith(w, http.StatusBadGateway, ErrorBody{Code: CodeServiceTooLarge}, err)
			case errors.Is(err, context.DeadlineExceeded):
				writeErr(w, http.StatusGatewayTimeout, fmt.Errorf("the service did not answer within %s", serviceTimeout))
			case errors.Is(err, syscall.ECONNREFUSED):
				writeErrWith(w, http.StatusBadGateway, ErrorBody{Code: CodeServiceSilent}, fmt.Errorf("nothing listens on port %d of the sandbox, or on loopback only", s.Port))
			default: // the error names the pod's address
				writeErr(w, http.StatusBadGateway, errors.New("the connection to the service failed"))
			}
		},
	}).ServeHTTP(w, r)
}

// boundedBody fails past left bytes: the answer has begun, so all that is left is to break it off.
type boundedBody struct {
	io.ReadCloser
	left int64
}

func (b *boundedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.left -= int64(n); b.left < 0 {
		return 0, errServiceAnswer
	}
	return n, err
}

// listPorts is what listens in the sandbox now, as its runner sees it.
func (p *Platform) listPorts(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	ports, err := p.Orch.Ports(r.Context(), sb)
	if err != nil {
		writeServiceErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ports)
}
