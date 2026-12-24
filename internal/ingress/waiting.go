package ingress

import (
	"context"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"agent-sandbox/internal/model"
)

// ServiceLookup finds the service a preview's port belongs to (nil: none), with its state now.
type ServiceLookup interface {
	PreviewService(ctx context.Context, sb *model.Sandbox) (*model.Service, error)
}

// serviceTTL is how long a looked up state answers for: a page whose assets all meet a port that
// does not listen asks the store once.
const serviceTTL = time.Second

// serviceKey changes with the pod and the port: a state is never carried over to another one.
type serviceKey struct {
	sandbox  string
	instance int
	port     int
}

type serviceEntry struct {
	until time.Time
	once  sync.Once
	s     *model.Service
}

type serviceCache struct {
	mu      sync.Mutex
	entries map[serviceKey]*serviceEntry
}

// service is the service behind sb's preview. It is asked for only when the port did not answer: a
// request the application serves costs nothing more. nil also when the state cannot be read.
func (h *Handler) service(r *http.Request, sb *model.Sandbox) *model.Service {
	if h.Services == nil || r.Context().Err() != nil { // the visitor left
		return nil
	}
	key, now := serviceKey{sb.ID, sb.Instance, sb.Preview.Port}, time.Now()
	h.services.mu.Lock()
	e := h.services.entries[key]
	if e == nil || now.After(e.until) {
		for k, old := range h.services.entries {
			if now.After(old.until) {
				delete(h.services.entries, k)
			}
		}
		if h.services.entries == nil {
			h.services.entries = map[serviceKey]*serviceEntry{}
		}
		e = &serviceEntry{until: now.Add(serviceTTL)}
		h.services.entries[key] = e
	}
	h.services.mu.Unlock()
	e.once.Do(func() {
		// For everyone who waits for it, not only the visitor who asked first.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
		defer cancel()
		s, err := h.Services.PreviewService(ctx, sb)
		if err != nil {
			if h.Log != nil {
				h.Log.Warn("preview: the state of its service", "sandbox_id", sb.ID, "err", err)
			}
			return
		}
		e.s = s
	})
	return e.s
}

// writeAsleep answers for a sandbox without a pod to ask. On its way up, or sent there by this
// request, it gets the page a starting service gets: a visitor sees one wait, not two.
func writeAsleep(w http.ResponseWriter, r *http.Request, sb *model.Sandbox) {
	switch {
	case sb.Status == model.StatusSleeping && opensSocket(r): // which wakes nothing
		writeState(w, r, http.StatusServiceUnavailable, "unavailable", "The sandbox is asleep",
			"A WebSocket does not wake it, any other request does.")
	case sb.Status == model.StatusCreating, sb.Status == model.StatusWaking, sb.Status == model.StatusRunning,
		sb.WakeOnPreview && (sb.Status == model.StatusSleeping || sb.Status == model.StatusStopping):
		writeStarting(w, r)
	default:
		writeState(w, r, http.StatusServiceUnavailable, "unavailable", "The sandbox is not running",
			"The sandbox of this preview is "+string(sb.Status)+".")
	}
}

func writeService(w http.ResponseWriter, r *http.Request, s *model.Service) {
	if s.State != model.ServiceFailed {
		writeStarting(w, r)
		return
	}
	// The reason and the log are the owner's to read: a visitor may be anyone with the link.
	writeState(w, r, http.StatusBadGateway, "upstream_failed", "The application did not start",
		"The service “"+s.Name+"” behind this preview has failed and is not started again by itself. Its owner finds the reason in the state and the log of the service.")
}

func writeStarting(w http.ResponseWriter, r *http.Request) {
	writeState(w, r, http.StatusServiceUnavailable, "unavailable", "Starting",
		"The application is starting.")
}

// retrySeconds is when to ask again, for the page and for programs.
const retrySeconds = "3"

// writeState is a page to someone who opens one and JSON to everything else: scripts, styles and
// calls of the application, which would take a page for their answer. A 503 is worth asking again.
func writeState(w http.ResponseWriter, r *http.Request, status int, code, title, text string) {
	again := status == http.StatusServiceUnavailable
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Add("Vary", "Accept, Sec-Fetch-Dest")
	if again {
		w.Header().Set("Retry-After", retrySeconds)
	}
	if !opensPage(r) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(struct {
			Error     string `json:"error"`
			Code      string `json:"code"`
			RequestID string `json:"request_id,omitempty"`
		}{title + ": " + text, code, r.Header.Get("X-Request-Id")})
		return
	}
	refresh := ""
	if again {
		refresh = `<meta http-equiv="refresh" content="` + retrySeconds + `">`
		text += " This page asks again by itself."
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, `<!doctype html>`+refresh+`<title>`+html.EscapeString(title)+`</title>
<body style="font-family:system-ui;margin:4rem auto;max-width:32rem"><h1>`+html.EscapeString(title)+`</h1>
<p>`+html.EscapeString(text)+`</p></body>
`)
}

// opensSocket: the request asks for a WebSocket.
func opensSocket(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

// opensPage: the answer is shown as a page. Browsers say what it is for; others by what they accept.
func opensPage(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	if r.Header.Get("Upgrade") != "" {
		return false
	}
	switch r.Header.Get("Sec-Fetch-Dest") {
	case "document", "iframe", "frame":
		return true
	case "":
		return strings.Contains(r.Header.Get("Accept"), "text/html")
	}
	return false
}
