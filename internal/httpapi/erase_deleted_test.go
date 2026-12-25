package httpapi

import (
	"errors"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// talked is a sandbox of alice with a finished conversation.
func talked(t *testing.T, eraseDeleted bool) (p *round2Pod, cost string) {
	t.Helper()
	p = newRound2Pod(t)
	p.s.orch.Cfg.EraseDeleted = eraseDeleted
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	p.talk(t, "main")
	p.talk(t, p.chat(t, "x"))
	return p, p.usage(t)
}

func (p *round2Pod) remove(t *testing.T, token, query string, status int, code string) {
	t.Helper()
	resp, body := call(t, "DELETE", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+query, token, nil, nil)
	if code != "" {
		wantErr(t, "DELETE "+query, resp, body, status, code)
	} else if resp.StatusCode != status {
		t.Fatalf("DELETE %s: %d %s", query, resp.StatusCode, body)
	}
}

func (p *round2Pod) gone(t *testing.T, erased bool, cost string) {
	t.Helper()
	p.api(t, "GET", "", nil, 404)
	if p.logged(t) == erased {
		t.Fatalf("erased %v, still logged %v", erased, !erased)
	}
	if now := p.usage(t); now != cost {
		t.Fatalf("usage was %s, is %s", cost, now)
	}
}

// A sandbox that is gone still has a conversation to delete, for who had it.
func TestDeleteTheConversationOfADeletedSandbox(t *testing.T) {
	for _, token := range []string{"alice-tok", "t0k"} {
		p, cost := talked(t, false)
		p.remove(t, "bob-tok", "?conversation=delete", 403, CodeForbidden) // while it exists
		p.remove(t, "alice-tok", "", 204, "")
		p.gone(t, false, cost)

		p.remove(t, "bob-tok", "?conversation=delete", 404, CodeNotFound)
		for _, query := range []string{"", "?conversation=keep", "?conversation=all"} {
			p.remove(t, token, query, 404, CodeNotFound)
		}
		p.gone(t, false, cost)

		p.remove(t, token, "?conversation=delete", 204, "")
		p.gone(t, true, cost)
		p.remove(t, token, "?conversation=delete", 204, "")
		p.remove(t, "bob-tok", "?conversation=delete", 404, CodeNotFound)
	}
	s := newStack(t)
	if resp, body := call(t, "DELETE", s.platform.URL+"/v1/sandboxes/sb_never?conversation=delete", "t0k", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("one that never was: %d %s", resp.StatusCode, body)
	}
}

// sandbox.deleted_conversations: delete. Only an administrator keeps a conversation, and the
// reconciler that finishes the deletion keeps it too.
func TestDeletedConversationsAreNotKept(t *testing.T) {
	for _, tc := range []struct {
		token, query string
		erased       bool
	}{{"alice-tok", "", true}, {"alice-tok", "?conversation=delete", true}, {"t0k", "", true}, {"t0k", "?conversation=keep", false}} {
		t.Run(tc.token+tc.query, func(t *testing.T) {
			p, cost := talked(t, true)
			p.remove(t, "alice-tok", "?conversation=keep", 403, CodeNotKept)
			p.remove(t, "bob-tok", "?conversation=keep", 403, CodeForbidden)
			p.api(t, "GET", "", nil, 200)
			p.s.rt.SetFailDelete(errors.New("refused"))
			p.remove(t, tc.token, tc.query, 502, CodeUpstream)
			p.s.rt.SetFailDelete(nil)
			p.s.orch.Reconcile(t.Context())
			p.s.orch.Reconcile(t.Context())
			p.gone(t, tc.erased, cost)
		})
	}
}

func TestExpiredSandboxTakesItsConversationAsConfigured(t *testing.T) {
	for _, erase := range []bool{false, true} {
		p, cost := talked(t, erase)
		sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		past := time.Now().Add(-time.Minute)
		sb.ExpiresAt = &past
		if err := p.base.UpdateSandbox(t.Context(), sb); err != nil {
			t.Fatal(err)
		}
		p.s.orch.Reconcile(t.Context())
		p.s.orch.Reconcile(t.Context())
		p.gone(t, erase, cost)
	}
}

// Turning the setting on erases nothing that was kept before.
func TestTurningDeletedConversationsOnErasesNothing(t *testing.T) {
	p, cost := talked(t, false)
	p.remove(t, "alice-tok", "", 204, "")
	p.s.orch.Cfg.EraseDeleted = true
	p.s.orch.Reconcile(t.Context())
	p.s.orch.Reconcile(t.Context())
	p.gone(t, false, cost)
}
