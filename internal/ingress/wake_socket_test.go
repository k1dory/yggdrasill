package ingress

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// The page of a development server left open asks for a WebSocket every second once its own is
// gone. That does not wake the sandbox; what a visitor or the application asks for does.
func TestAWebSocketDoesNotWakeTheSandbox(t *testing.T) {
	h, w := previewOf(t, nil, func(sb *model.Sandbox) { sb.Status = model.StatusSleeping })
	for _, name := range []string{"websocket", "WebSocket"} {
		rec := visit(h, "GET", "Connection", "Upgrade", "Upgrade", name, "Sec-WebSocket-Protocol", "vite-ping")
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "asleep") {
			t.Errorf("%s: %d %s", name, rec.Code, rec.Body)
		}
	}
	time.Sleep(100 * time.Millisecond) // the wake is not waited for
	if n := w.n.Load(); n != 0 {
		t.Fatalf("woken %d times by a WebSocket", n)
	}
	for i, headers := range [][]string{asPage, {"Accept", "*/*", "Sec-Fetch-Dest", "empty"}, {"Connection", "Upgrade", "Upgrade", "h2c"}} {
		visit(h, "GET", headers...)
		for end := time.Now().Add(5 * time.Second); w.n.Load() != int32(i+1); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("%v did not wake it", headers)
			}
		}
	}
}
