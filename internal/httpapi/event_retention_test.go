package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// Old events go only once the operator set a retention. Then a reader with a cursor from before
// the deletion is told, one that starts anew reads what is left page by page, and the
// conversation is still whole.
func TestReadersAreToldOfDeletedEvents(t *testing.T) {
	s := newStack(t)
	ctx, api := t.Context(), s.platform.URL
	resp, body := call(t, "POST", api+"/v1/sandboxes", "t0k", map[string]any{"name": "r", "slug": "backend-dev", "owner": "alice"}, nil)
	var sb model.Sandbox
	if err := json.Unmarshal(body, &sb); err != nil || resp.StatusCode != 201 {
		t.Fatalf("create: %d %s", resp.StatusCode, body)
	}
	old := time.Now().Add(-72 * time.Hour)
	var ids []int64
	add := func(typ, data string, at time.Time) {
		e := &model.Event{SandboxID: sb.ID, Tenant: sb.Tenant, Slug: sb.Slug, Type: typ, Data: data, At: at}
		if err := s.orch.Store.AppendEvent(ctx, e); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.ID)
	}
	add(model.EventInput, "an old message", old)
	add(model.EventEgressOK, "{}", old)
	add(model.EventInput, "another old message", old)
	add(model.EventEgressOK, "{}", old)
	for range 3 {
		add(model.EventEgressOK, "{}", time.Now())
	}
	events := api + "/v1/sandboxes/" + sb.ID + "/events"
	get := func(url string) (int, http.Header, []model.Event, ErrorBody) {
		t.Helper()
		resp, body := call(t, "GET", url, "t0k", nil, nil)
		var evs []model.Event
		var e ErrorBody
		_ = json.Unmarshal(body, &evs)
		_ = json.Unmarshal(body, &e)
		return resp.StatusCode, resp.Header, evs, e
	}
	cursor := fmt.Sprintf("%s?stream=false&after=%d", events, ids[0])
	s.orch.Reconcile(ctx)
	if code, _, evs, _ := get(cursor); code != 200 || len(evs) != 6 {
		t.Fatalf("nothing is deleted by default: %d, %d events", code, len(evs))
	}

	s.orch.Cfg.EventRetention = 24 * time.Hour
	s.orch.Reconcile(ctx)
	code, _, _, e := get(cursor)
	if code != http.StatusGone || e.Code != "cursor_expired" || !strings.Contains(e.Error, fmt.Sprintf("after=%d", ids[3])) {
		t.Fatalf("a cursor from before the deletion: %d %+v", code, e)
	}
	if code, _, _, e := get(fmt.Sprintf("%s/v1/trace?type=%s&after=%d", api, model.EventEgressOK, ids[0])); code != http.StatusGone || e.Code != "cursor_expired" {
		t.Fatalf("trace: %d %+v", code, e)
	}
	if code, _, _, e := get(fmt.Sprintf("%s/v1/trace?type=%s&after=%d", api, model.EventInput, ids[0])); code != 200 {
		t.Fatalf("no input was deleted, the cursor is good: %d %+v", code, e)
	}

	// From the beginning: what is left, page by page to the end.
	var got []int64
	for url, pages := events+"?stream=false&limit=2", 0; url != "" && pages < 10; pages++ {
		code, h, evs, e := get(url)
		if code != 200 {
			t.Fatalf("page %d: %d %+v", pages, code, e)
		}
		if pages == 0 && h.Get("X-Events-Deleted-Through") != fmt.Sprint(ids[3]) {
			t.Fatalf("X-Events-Deleted-Through %q, want %d", h.Get("X-Events-Deleted-Through"), ids[3])
		}
		for _, e := range evs {
			got = append(got, e.ID)
		}
		url = ""
		if next := h.Get("X-Next-Cursor"); next != "" {
			url = events + "?stream=false&limit=2&after=" + next
		}
	}
	if fmt.Sprint(got) != fmt.Sprint(ids[4:]) {
		t.Fatalf("read %v, want %v", got, ids[4:])
	}

	// The stream refuses the old cursor before it starts, and serves a good one.
	resp, _ = call(t, "GET", events, "t0k", nil, map[string]string{"Last-Event-ID": fmt.Sprint(ids[0])})
	if resp.StatusCode != http.StatusGone {
		t.Fatalf("stream with an old cursor: %d", resp.StatusCode)
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(sctx, "GET", events, nil)
	req.Header.Set("Authorization", "Bearer t0k")
	stream, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	buf := make([]byte, 32)
	if _, err := io.ReadFull(stream.Body, buf); err != nil || !strings.HasPrefix(string(buf), fmt.Sprintf("id: %d\n", ids[4])) {
		t.Fatalf("stream from the beginning: %q %v", buf, err)
	}

	var msgs []model.Message
	_, body = call(t, "GET", fmt.Sprintf("%s/v1/sandboxes/%s/messages?after=%d", api, sb.ID, ids[0]-1), "t0k", nil, nil)
	if err := json.Unmarshal(body, &msgs); err != nil || len(msgs) != 2 {
		t.Fatalf("the conversation must stay whole: %s", body)
	}
}
