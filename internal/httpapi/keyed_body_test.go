package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// wakeFails is a store that records a run, but its caller is told of an error; the sandbox is put to
// sleep at that moment and is not woken: its tenant's lock cannot be had.
type wakeFails struct {
	store.Store
	on atomic.Bool
}

func (s *wakeFails) CreateKeyedRun(ctx context.Context, r *model.Run, e *model.Event, said *store.KeyedSaid) error {
	if err := s.Store.CreateKeyedRun(ctx, r, e, said); err != nil || !s.on.Load() {
		return err
	}
	sb, err := s.GetSandbox(ctx, r.SandboxID)
	if err != nil {
		return err
	}
	sb.Status = model.StatusSleeping
	return errors.Join(errors.New("fixture: no answer to the commit"), s.UpdateSandbox(ctx, sb))
}

func (s *wakeFails) WithTenantLock(ctx context.Context, name string, fn func(context.Context) error) error {
	if s.on.Load() && name == "alice" {
		return errors.New("fixture: no lock")
	}
	return s.Store.WithTenantLock(ctx, name, fn)
}

// The first attempt delivers and then answers with an error (see wakeFails), which
// frees the key. It still remembers its request: another body is refused, the same one gets the
// delivery. A key that delivered nothing takes any body.
func TestAKeyWithADeliveryRemembersItsBody(t *testing.T) {
	for _, pg := range []bool{false, true} {
		for _, path := range []string{"/messages", "/runs"} {
			t.Run(map[bool]string{false: "memory", true: "postgres"}[pg]+path, func(t *testing.T) {
				s := newStack(t)
				st := &wakeFails{Store: s.orch.Store}
				if pg {
					st.Store = reviewPostgres(t)
				}
				s.orch.Store = st
				id := deliverySandbox(t, st, deliverNew)
				post := func(key, text string) (int, string) {
					t.Helper()
					body := map[string]string{"text": text}
					if path == "/runs" {
						body = map[string]string{"task": text}
					}
					resp, out := call(t, "POST", s.platform.URL+"/v1/sandboxes/"+id+path, "alice-tok", body, map[string]string{"Idempotency-Key": key})
					var m struct {
						ID        string `json:"id"`
						MessageID string `json:"message_id"`
					}
					_ = json.Unmarshal(out, &m)
					return resp.StatusCode, m.ID + m.MessageID
				}
				st.on.Store(true)
				if code, _ := post("k", deliveredText); code != 500 {
					t.Fatalf("the first attempt: %d", code)
				}
				st.on.Store(false)
				if code, _ := post("k", "another"); code != 422 {
					t.Errorf("another body: %d", code)
				}
				code, first := post("k", deliveredText)
				if code != 201 && code != 202 || first == "" {
					t.Fatalf("the same body: %d %q", code, first)
				}
				if _, again := post("k", deliveredText); again != first {
					t.Errorf("answered %q, then %q", first, again)
				}
				if runs, err := st.ListRuns(t.Context(), id); err != nil || len(runs) != 1 {
					t.Errorf("%d runs %v", len(runs), err)
				}
				if code, _ := post("free", ""); code != 400 {
					t.Errorf("no text: %d", code)
				}
				if code, _ := post("free", "text"); code != 201 && code != 202 {
					t.Errorf("a key that delivered nothing: %d", code)
				}
			})
		}
	}
}
