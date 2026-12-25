package httpapi

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A service that answers while it still reads gets the whole request, and one over the limit does
// not reach it at all, whether it says its length or not.
func TestAServiceGetsTheWholeRequestOrNone(t *testing.T) {
	var reached atomic.Int32
	p, _ := servedPod(t, newStack(t), func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		c := http.NewResponseController(w)
		_ = c.EnableFullDuplex()
		w.WriteHeader(200)
		_ = c.Flush()
		_, _ = io.Copy(w, r.Body)
	})
	send := func(body io.Reader) (int, int, error) {
		t.Helper()
		req, _ := http.NewRequest("POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/services/web/proxy/", body)
		req.Header.Set("Authorization", "Bearer t0k")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		n, err := io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, int(n), err
	}
	big := strings.Repeat("x", maxServiceRequest)
	for range 5 {
		if status, n, err := send(strings.NewReader(big)); status != 200 || n != len(big) || err != nil {
			t.Fatalf("%d, %d bytes of %d, %v", status, n, len(big), err)
		}
	}
	reached.Store(0)
	if status, _, _ := send(io.MultiReader(strings.NewReader(big), strings.NewReader("x"))); status != 413 || reached.Load() != 0 {
		t.Fatalf("over the limit without a length: %d, reached %d times", status, reached.Load())
	}
}

// While a client holds the body open the sandbox may go to sleep or move, and its old address
// becomes another sandbox's: the request must not arrive there.
func TestABodyHeldOpenDoesNotReachTheOldAddress(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(t *testing.T, p *round2Pod)
		status int
		code   string
	}{
		{"asleep", func(t *testing.T, p *round2Pod) {
			if _, err := p.s.orch.Sleep(t.Context(), p.sb.ID, true); err != nil {
				t.Fatal(err)
			}
		}, 409, CodeNotRunning},
		{"another address", func(t *testing.T, p *round2Pod) {
			sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
			if err != nil {
				t.Fatal(err)
			}
			sb.IP = "127.0.0.1x" // no address at all: only the old one would answer
			if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
				t.Fatal(err)
			}
		}, 502, CodeUpstream},
		{"no service", func(t *testing.T, p *round2Pod) { p.service(t, "DELETE", "web", nil, 204) }, 404, CodeNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			var reached atomic.Int32
			p, _ := servedPod(t, newStack(t), func(http.ResponseWriter, *http.Request) { reached.Add(1) })
			resp, body := p.heldOpen(t, func() { c.change(t, p) })
			p.wantRefusal(t, c.name, resp, body, c.status, c.code)
			if reached.Load() != 0 {
				t.Error("the old address got the request")
			}
		})
	}
}

func TestABodyThatDoesNotArrive(t *testing.T) {
	was := serviceBodyTimeout
	serviceBodyTimeout = 200 * time.Millisecond
	defer func() { serviceBodyTimeout = was }()
	p, _ := servedPod(t, newStack(t), func(http.ResponseWriter, *http.Request) { t.Error("reached") })
	resp, body := p.heldOpen(t, func() { time.Sleep(time.Second) })
	p.wantRefusal(t, "a body that stops", resp, body, 408, CodeTimeout)
}

// heldOpen posts to the service and, with the handler waiting for the rest of the body, calls while.
func (p *round2Pod) heldOpen(t *testing.T, while func()) (*http.Response, string) {
	t.Helper()
	conn, err := net.Dial("tcp", strings.TrimPrefix(p.s.platform.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	// The server says "continue" when the handler begins to read the body.
	fmt.Fprintf(conn, "POST /v1/sandboxes/%s/services/web/proxy/ HTTP/1.1\r\nHost: api\r\nAuthorization: Bearer t0k\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n", p.sb.ID)
	in := bufio.NewReader(conn)
	if line, err := in.ReadString('\n'); err != nil || !strings.Contains(line, "100 Continue") {
		t.Fatalf("%q %v", line, err)
	}
	_, _ = in.ReadString('\n')
	while()
	_, _ = io.WriteString(conn, "body")
	resp, err := http.ReadResponse(in, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}
