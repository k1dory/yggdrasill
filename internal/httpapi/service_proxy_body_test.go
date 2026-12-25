package httpapi

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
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
