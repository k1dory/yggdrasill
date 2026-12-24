package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"agent-sandbox/internal/store"
)

// A bare "not found" names the address that was asked for; an error that already says what is
// missing is left as it is.
func TestNotFoundBodySaysWhat(t *testing.T) {
	for _, c := range []struct {
		err  error
		want string
	}{
		{store.ErrNotFound, "not found: /v1/sandboxes/sb_x"},
		{errors.New("run r1: not found"), "run r1: not found"},
	} {
		h := logRequests(slog.New(slog.NewJSONHandler(io.Discard, nil)), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { writeErr(w, http.StatusNotFound, c.err) }))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sandboxes/sb_x?token=hunter2", nil))
		var body ErrorBody
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusNotFound || body.Error != c.want || body.Code != CodeNotFound {
			t.Errorf("got %d %+v, want %q", w.Code, body, c.want)
		}
	}
}
