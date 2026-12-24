package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// fakeServices is the state of the service behind the preview; asked counts the look-ups.
type fakeServices struct {
	s     *model.Service
	err   error
	asked atomic.Int32
}

func (f *fakeServices) PreviewService(context.Context, *model.Sandbox) (*model.Service, error) {
	f.asked.Add(1)
	return f.s, f.err
}

type wakes struct{ n atomic.Int32 }

func (w *wakes) Wake(context.Context, string) (*model.Sandbox, error) { w.n.Add(1); return nil, nil }
func (w *wakes) Touch(context.Context, string)                        {}

// closedPort is a port of this host nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func previewOf(t *testing.T, services ServiceLookup, change func(*model.Sandbox)) (*Handler, *wakes) {
	t.Helper()
	st, now := store.NewMemory(), time.Now()
	sb := &model.Sandbox{ID: "sb_1", Name: "shop", Slug: "dev", Tenant: "acme", Owner: "alice", Status: model.StatusRunning, IP: "127.0.0.1", WakeOnPreview: true,
		CreatedAt: now, LastActivity: now, Preview: &model.Preview{Port: closedPort(t), Access: model.AccessLink, Host: lifecycleHost}}
	change(sb)
	if err := st.CreateSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
	w := &wakes{}
	h := &Handler{Store: st, Waker: w, Services: services}
	t.Cleanup(h.Close)
	return h, w
}

func visit(h *Handler, method string, headers ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "https://"+lifecycleHost+"/", nil)
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

var asPage = []string{"Accept", "text/html,application/xhtml+xml,*/*;q=0.8"}

// From the wake to the service that answers a visitor sees one page, which asks again by itself.
func TestOneWaitFromTheWakeToTheService(t *testing.T) {
	starting := &fakeServices{s: &model.Service{Name: "web", State: model.ServiceStarting}}
	var pages []string
	for _, tc := range []struct {
		status model.SandboxStatus
		wakes  int32
	}{{model.StatusSleeping, 1}, {model.StatusWaking, 0}, {model.StatusRunning, 0}} {
		h, w := previewOf(t, starting, func(sb *model.Sandbox) { sb.Status = tc.status })
		rec := visit(h, "GET", asPage...)
		if rec.Code != 503 || rec.Header().Get("Retry-After") == "" || rec.Header().Get("Cache-Control") != "no-store" || !strings.Contains(rec.Body.String(), `http-equiv="refresh"`) {
			t.Fatalf("%s: %d %v %s", tc.status, rec.Code, rec.Header(), rec.Body)
		}
		pages = append(pages, rec.Body.String())
		for end := time.Now().Add(2 * time.Second); w.n.Load() < tc.wakes && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		if w.n.Load() != tc.wakes {
			t.Errorf("%s: woken %d times", tc.status, w.n.Load())
		}
	}
	if pages[0] != pages[1] || pages[1] != pages[2] {
		t.Errorf("the page changes on the way: %q", pages)
	}
	// Nobody wakes this one: no promise that it starts.
	h, w := previewOf(t, starting, func(sb *model.Sandbox) { sb.Status, sb.WakeOnPreview = model.StatusSleeping, false })
	if rec := visit(h, "GET", asPage...); rec.Code != 503 || !strings.Contains(rec.Body.String(), "sleeping") || w.n.Load() != 0 {
		t.Errorf("%d %s", rec.Code, rec.Body)
	}
}

// Scripts, API calls and sockets get JSON: they would take a page for their answer.
func TestOnlyAPageIsAnsweredWithAPage(t *testing.T) {
	h, _ := previewOf(t, &fakeServices{s: &model.Service{Name: "web", State: model.ServiceStarting}}, func(*model.Sandbox) {})
	for name, tc := range map[string]struct {
		method  string
		headers []string
		page    bool
	}{
		"navigation":          {"GET", []string{"Accept", "text/html", "Sec-Fetch-Dest", "document"}, true},
		"frame":               {"GET", []string{"Accept", "text/html", "Sec-Fetch-Dest", "iframe"}, true},
		"script":              {"GET", []string{"Accept", "*/*", "Sec-Fetch-Dest", "script"}, false},
		"fetch that has html": {"GET", []string{"Accept", "text/html", "Sec-Fetch-Dest", "empty"}, false},
		"curl":                {"GET", []string{"Accept", "*/*"}, false},
		"form":                {"POST", asPage, false},
		"socket":              {"GET", []string{"Accept", "text/html", "Connection", "Upgrade", "Upgrade", "websocket"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			rec := visit(h, tc.method, tc.headers...)
			page := strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html")
			if rec.Code != 503 || rec.Header().Get("Retry-After") == "" || page != tc.page {
				t.Fatalf("%d %v %s", rec.Code, rec.Header(), rec.Body)
			}
			var e struct{ Error, Code string }
			if err := json.Unmarshal(rec.Body.Bytes(), &e); !page && (err != nil || e.Error == "" || e.Code != "unavailable") {
				t.Fatalf("%s: %v", rec.Body, err)
			}
		})
	}
}

// A failed service is said to have failed, and nothing of its log or its reason is shown.
func TestAFailedServiceIsSaidWithoutItsLog(t *testing.T) {
	h, _ := previewOf(t, &fakeServices{s: &model.Service{Name: "web", State: model.ServiceFailed, Error: "reason-text", Log: "log-text"}}, func(*model.Sandbox) {})
	for _, headers := range [][]string{asPage, {"Accept", "*/*"}} {
		rec := visit(h, "GET", headers...)
		body := rec.Body.String()
		if rec.Code != 502 || !strings.Contains(body, "web") || !strings.Contains(body, "did not start") || strings.Contains(body, "refresh\"") || rec.Header().Get("Retry-After") != "" {
			t.Errorf("%d %v %s", rec.Code, rec.Header(), body)
		}
		if strings.Contains(body, "log-text") || strings.Contains(body, "reason-text") {
			t.Errorf("tells too much: %s", body)
		}
	}
}

// Without a service on the port, with one that runs, or when nobody can tell, a silent port is the
// 502 it was.
func TestASilentPortWithoutAServiceIsA502(t *testing.T) {
	for name, services := range map[string]ServiceLookup{
		"none":       &fakeServices{},
		"running":    &fakeServices{s: &model.Service{Name: "web", State: model.ServiceRunning}},
		"unreadable": &fakeServices{err: errors.New("the store is away")},
		"not wired":  nil,
	} {
		t.Run(name, func(t *testing.T) {
			h, _ := previewOf(t, services, func(*model.Sandbox) {})
			if rec := visit(h, "GET", asPage...); rec.Code != 502 || !strings.Contains(rec.Body.String(), "not answering on port") {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
		})
	}
}

// The state is not read for a request the application serves, and once for all the assets of a
// page that meet a silent port together; a new pod is asked about anew.
func TestTheStateIsReadOnceForAPage(t *testing.T) {
	services := &fakeServices{s: &model.Service{Name: "web", State: model.ServiceStarting}}
	_, port, _ := lifecycleBackend(t)
	h, _ := previewOf(t, services, func(sb *model.Sandbox) { sb.Preview.Port = port })
	for range 20 {
		if rec := visit(h, "GET"); rec.Code != 200 {
			t.Fatal(rec.Code)
		}
	}
	if n := services.asked.Load(); n != 0 {
		t.Fatalf("asked %d times about an application that answers", n)
	}
	h, _ = previewOf(t, services, func(sb *model.Sandbox) { sb.Instance = 1 })
	begun := time.Now()
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if rec := visit(h, "GET"); rec.Code != 503 {
				t.Error(rec.Code)
			}
		})
	}
	wg.Wait()
	if most := int32(time.Since(begun)/serviceTTL) + 1; services.asked.Load() > most {
		t.Fatalf("asked %d times for one page", services.asked.Load())
	}
	before := services.asked.Load()
	sb, err := h.Store.SandboxByPreviewHost(t.Context(), lifecycleHost)
	if err != nil {
		t.Fatal(err)
	}
	next := *sb
	next.Instance = 2
	h.service(httptest.NewRequest(http.MethodGet, "/", nil), &next)
	if services.asked.Load() != before+1 {
		t.Fatal("the state of the former pod answers for the new one")
	}
}
