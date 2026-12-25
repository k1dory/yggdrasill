package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/ingress"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// servedPod is a running sandbox at 127.0.0.1 with the private service web, served by h.
func servedPod(t *testing.T, s *stack, h http.HandlerFunc) (p *round2Pod, app *httptest.Server) {
	t.Helper()
	p = round2PodOf(t, s)
	app = httptest.NewServer(h)
	t.Cleanup(app.Close)
	sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	sb.Status, sb.IP = model.StatusRunning, "127.0.0.1"
	if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
		t.Fatal(err)
	}
	p.service(t, "PUT", "web", map[string]any{"command": "x", "port": portOf(t, app.URL), "private": true}, 201)
	return p, app
}

func portOf(t *testing.T, raw string) int {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(u.Host)
	n, _ := strconv.Atoi(port)
	return n
}

func (p *round2Pod) proxy(t *testing.T, method, path string, body any, h map[string]string) (*http.Response, string) {
	t.Helper()
	resp, out := rawCall(t, method, p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/services/web/proxy"+path, "t0k", body, h)
	return resp, string(out)
}

func (p *round2Pod) wantRefusal(t *testing.T, what string, resp *http.Response, body string, status int, code string) {
	t.Helper()
	var e ErrorBody
	_ = json.Unmarshal([]byte(body), &e)
	if resp.StatusCode != status || e.Code != code || e.RequestID == "" || resp.Header.Get("X-Service-Response") != "" {
		t.Errorf("%s: %d %s %v, want %d %s", what, resp.StatusCode, body, resp.Header, status, code)
	}
	if strings.Contains(body, "127.0.0.1") {
		t.Errorf("%s names the pod's address: %s", what, body)
	}
}

func TestARequestToAServiceAndItsAnswer(t *testing.T) {
	p, _ := servedPod(t, newStack(t), func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		for name, v := range map[string]string{"Set-Cookie": "session=1", "X-Own": "yes", "X-Request-Id": "forged", "Location": "/elsewhere"} {
			w.Header().Set(name, v)
		}
		w.WriteHeader(http.StatusTeapot)
		fmt.Fprintf(w, "%s %s auth=%q cookie=%q own=%q body=%q", r.Method, r.RequestURI, r.Header.Get("Authorization"), r.Header.Get("Cookie"), r.Header.Get("X-Mine"), b)
	})
	before, _ := p.base.GetSandbox(t.Context(), p.sb.ID)
	time.Sleep(5 * time.Millisecond)
	for _, method := range []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		resp, body := p.proxy(t, method, "/a%2Fb/%D1%84?q=1&q=%20", "in", map[string]string{"Cookie": "c=1", "X-Mine": "m"})
		if want := method + ` /a%2Fb/%D1%84?q=1&q=%20 auth="" cookie="" own="m" body="in"`; resp.StatusCode != 418 || body != want {
			t.Errorf("%d %s\nwant 418 %s", resp.StatusCode, body, want)
		}
		h := resp.Header
		if h.Get("Set-Cookie") != "" || h.Get("X-Own") != "yes" || h.Get("X-Service-Response") != "1" || h.Get("Location") != "/elsewhere" ||
			slices.Contains(h.Values("X-Request-Id"), "forged") || h.Get("Content-Security-Policy") != "sandbox" {
			t.Errorf("%s: %v", method, h)
		}
	}
	if resp, _ := p.proxy(t, "HEAD", "/", nil, nil); resp.StatusCode != 418 {
		t.Errorf("HEAD: %d", resp.StatusCode)
	}
	if after, _ := p.base.GetSandbox(t.Context(), p.sb.ID); !after.LastActivity.After(before.LastActivity) {
		t.Error("a request is not activity")
	}
}

func TestWhatAServiceMayNotSendOrGet(t *testing.T) {
	big := strings.Repeat("x", 1<<20)
	p, app := servedPod(t, newStack(t), func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/long":
			w.Header().Set("Content-Length", strconv.Itoa(maxServiceResponse+1))
			w.WriteHeader(200)
		case "/full", "/endless":
			n := 25
			if r.URL.Path == "/endless" {
				n = 27
			}
			for range n {
				if _, err := io.WriteString(w, big); err != nil {
					return
				}
				w.(http.Flusher).Flush()
			}
		default:
			b, _ := io.ReadAll(r.Body)
			_, _ = w.Write(b)
		}
	})
	if resp, body := p.proxy(t, "POST", "/echo", big, nil); resp.StatusCode != 200 || len(body) != 1<<20 {
		t.Errorf("1 MiB: %d, %d bytes", resp.StatusCode, len(body))
	}
	resp, body := p.proxy(t, "POST", "/echo", big+"x", nil)
	p.wantRefusal(t, "over 1 MiB", resp, body, 413, CodeTooLarge)
	resp, body = p.proxy(t, "GET", "/long", nil, nil)
	p.wantRefusal(t, "over 25 MiB", resp, body, 502, CodeServiceTooLarge)
	if resp, body := p.proxy(t, "GET", "/full", nil, nil); resp.StatusCode != 200 || len(body) != maxServiceResponse {
		t.Errorf("25 MiB: %d, %d bytes", resp.StatusCode, len(body))
	}
	resp, body = p.proxy(t, "GET", "/", nil, map[string]string{"Connection": "Upgrade", "Upgrade": "websocket"})
	p.wantRefusal(t, "a WebSocket", resp, body, 400, CodeBadRequest)

	// Without a length the answer has begun: it is broken off, not ended as if it were whole.
	req, _ := http.NewRequest("GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/services/web/proxy/endless", nil)
	req.Header.Set("Authorization", "Bearer t0k")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if n, err := io.Copy(io.Discard, r.Body); err == nil || n > maxServiceResponse {
		t.Errorf("an answer without end: %d bytes, %v", n, err)
	}

	app.Close()
	resp, body = p.proxy(t, "GET", "/", nil, nil)
	p.wantRefusal(t, "nobody listens", resp, body, 502, CodeServiceSilent)
	p.service(t, "DELETE", "web", nil, 204)
	resp, body = p.proxy(t, "GET", "/", nil, nil)
	p.wantRefusal(t, "not declared", resp, body, 404, CodeNotFound)
}

func TestAServiceOfASleepingSandboxIsNotWoken(t *testing.T) {
	p, _ := servedPod(t, newStack(t), func(http.ResponseWriter, *http.Request) { t.Error("reached") })
	if _, err := p.s.orch.Sleep(t.Context(), p.sb.ID, true); err != nil {
		t.Fatal(err)
	}
	resp, body := p.proxy(t, "GET", "/", nil, nil)
	p.wantRefusal(t, "asleep", resp, body, 409, CodeNotRunning)
	resp, out := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/ports", "t0k", nil, nil)
	p.wantRefusal(t, "ports asleep", resp, string(out), 409, CodeNotRunning)
	if sb, _ := p.base.GetSandbox(t.Context(), p.sb.ID); sb.Status != model.StatusSleeping {
		t.Fatalf("it is %s", sb.Status)
	}
}

// No preview shows a private service, whichever of the two came first.
func TestAPrivateServiceHasNoPreview(t *testing.T) {
	for _, pg := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "postgres"}[pg], func(t *testing.T) {
			s := newStack(t)
			if pg {
				st := reviewPostgres(t)
				s.orch.Store, s.reg.Store = st, st
			}
			p, app := servedPod(t, s, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "secret page") })
			port, api := portOf(t, app.URL), p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID
			shown := func() int {
				sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
				if err != nil {
					t.Fatal(err)
				}
				w, r := httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil)
				r.Host = "none"
				if sb.Preview != nil {
					r.Host = sb.Preview.Host
				}
				(&ingress.Handler{Store: p.base}).ServeHTTP(w, r)
				return w.Code
			}
			open := func(want int) (e ErrorBody) {
				t.Helper()
				resp, out := call(t, "PUT", api+"/preview", "t0k", map[string]any{"port": port, "access": "link"}, nil)
				if _ = json.Unmarshal(out, &e); resp.StatusCode != want {
					t.Fatalf("%d %s, want %d", resp.StatusCode, out, want)
				}
				return e
			}
			web := func(private bool) map[string]any {
				return map[string]any{"command": "x", "port": port, "private": private}
			}
			if e := open(409); e.Code != CodeServicePrivate {
				t.Fatalf("%+v", e)
			}
			private, err := p.base.GetService(t.Context(), p.sb.ID, "web")
			if err != nil || !private.Private {
				t.Fatalf("%+v %v", private, err)
			}
			if s, _ := p.service(t, "PUT", "web", web(false), 200); s.Private {
				t.Fatalf("%+v", s)
			}
			if s, _ := p.base.GetService(t.Context(), p.sb.ID, "web"); s.Private || s.Revision != private.Revision {
				t.Fatalf("the flag restarts the service: %+v", s)
			}
			open(200)
			if got := shown(); got != 200 {
				t.Fatalf("an open preview answers %d", got)
			}
			if _, code := p.service(t, "PUT", "web", web(true), 409); code != CodeServicePrivate {
				t.Fatal(code)
			}
			// Both at once: each saw the state before the other.
			sb, _ := p.base.GetSandbox(t.Context(), p.sb.ID)
			preview := sb.Preview
			sb.Preview = nil
			if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
			p.service(t, "PUT", "web", web(true), 200)
			sb, _ = p.base.GetSandbox(t.Context(), p.sb.ID)
			sb.Preview = preview
			if err := p.base.UpdateSandbox(t.Context(), sb); !errors.Is(err, store.ErrServicePrivate) {
				t.Fatalf("the preview is opened: %v", err)
			}
			if s, _ := p.service(t, "PUT", "web", map[string]any{"command": "y", "port": port}, 200); !s.Private {
				t.Fatalf("a PUT without the flag ends it: %+v", s)
			}
			open(409)
			if got := shown(); got != 404 {
				t.Fatalf("the preview of a private service answers %d", got)
			}
		})
	}
}

func TestThePortsOfASandbox(t *testing.T) {
	answer := model.FSResult{OK: true, Ports: []model.Port{{Port: 3000, Address: "0.0.0.0", Public: true}, {Port: 4480, Address: "127.0.0.1"}, {Port: 5432, Address: "127.0.0.1"}}}
	p, asked := filesPod(t, func(model.FSRequest) model.FSResult { return answer })
	p.service(t, "PUT", "web", dev(3000), 201)
	before, _ := p.base.GetSandbox(t.Context(), p.sb.ID)
	got := string(p.api(t, "GET", "/ports", nil, 200))
	if want := `[{"port":3000,"address":"0.0.0.0","public":true,"service":"web"},{"port":5432,"address":"127.0.0.1","public":false}]`; strings.TrimSpace(got) != want {
		t.Fatalf("%s\nwant %s", got, want)
	}
	if req := <-asked; req.Op != model.FSPorts {
		t.Fatalf("%+v", req)
	}
	if after, _ := p.base.GetSandbox(t.Context(), p.sb.ID); !after.LastActivity.Equal(before.LastActivity) {
		t.Fatal("asking for the ports is activity")
	}
	answer = model.FSResult{Error: model.FSUnknownOp + "ports"}
	resp, out := call(t, "GET", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/ports", "t0k", nil, nil)
	p.wantRefusal(t, "an older runner", resp, string(out), 409, CodeRunnerOutdated)
}
