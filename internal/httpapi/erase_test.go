package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

const confidential = "said-in-confidence"

// hears fails when an answer of the API still repeats what was said.
func (p *round2Pod) hears(t *testing.T, paths ...string) {
	t.Helper()
	for _, path := range paths {
		if body := p.api(t, "GET", path, nil, 200); strings.Contains(string(body), confidential) {
			t.Fatalf("GET %s: %s", path, body)
		}
	}
}

// logged says whether the sandbox's events or runs still hold what was said.
func (p *round2Pod) logged(t *testing.T) bool {
	t.Helper()
	evs, err := p.base.QueryEvents(t.Context(), store.Filter{SandboxID: p.sb.ID, Limit: 1000})
	if err != nil {
		t.Fatal(err)
	}
	runs, err := p.base.ListRuns(t.Context(), p.sb.ID)
	if err != nil || len(runs) == 0 {
		t.Fatalf("runs %v %v", runs, err)
	}
	body, _ := json.Marshal([]any{evs, runs})
	return strings.Contains(string(body), confidential)
}

// usage is the total bill, without pod time: the pod of the test runs on.
func (p *round2Pod) usage(t *testing.T) string {
	t.Helper()
	resp, body := call(t, "GET", p.s.platform.URL+"/v1/usage", "t0k", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("usage: %d %s", resp.StatusCode, body)
	}
	var u struct{ Total map[string]any }
	if err := json.Unmarshal(body, &u); err != nil || u.Total["runs"] == nil {
		t.Fatalf("usage: %s %v", body, err)
	}
	delete(u.Total, "pod_seconds")
	total, _ := json.Marshal(u.Total)
	return string(total)
}

// talk is one run of the chat with an answer that cost something.
func (p *round2Pod) talk(t *testing.T, chat string) model.Run {
	t.Helper()
	r, _ := p.sayIn(t, chat, confidential)
	p.runID = r.ID
	p.claim(t)
	if code, body := p.post(t, "u-"+r.ID, round2UsageLine+"\n"+`{"type":"assistant","message":{"content":[{"type":"text","text":"`+confidential+`"}]}}`); code != 200 {
		t.Fatalf("output: %d %s", code, body)
	}
	p.end(t, r, "s-"+r.ID)
	return r
}

func TestDeleteChatErasesWhatWasSaidAndKeepsItsCost(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, confidential)
	p.runID = ""
	r, _ := p.sayIn(t, chat, confidential)
	p.runID = r.ID
	if body := p.api(t, "DELETE", "/chats/"+chat, nil, 409); !strings.Contains(string(body), r.ID) {
		t.Fatalf("while it waits: %s", body)
	}
	p.claim(t)
	if body := p.api(t, "DELETE", "/chats/"+chat, nil, 409); !strings.Contains(string(body), "cancel") {
		t.Fatalf("while it runs: %s", body)
	}
	p.end(t, r, "s1")
	p.talk(t, chat)
	cost := p.usage(t)

	p.api(t, "DELETE", "/chats/main", nil, 400)
	p.api(t, "DELETE", "/chats/chat_none", nil, 404)
	p.api(t, "DELETE", "/chats/"+chat, nil, 204)
	p.api(t, "DELETE", "/chats/"+chat, nil, 204)
	p.api(t, "DELETE", "/chats/"+chat+"/messages", nil, 404)
	p.hears(t, "/chats", "/runs", "/messages?raw=true")
	p.api(t, "GET", "/messages?chat="+chat, nil, 404)
	p.api(t, "POST", "/messages", map[string]string{"text": "x", "chat": chat}, 404)
	p.api(t, "POST", "/runs", map[string]string{"task": "x", "chat": chat}, 404)
	p.api(t, "PATCH", "/chats/"+chat, map[string]string{"title": "x"}, 404)
	if p.logged(t) {
		t.Fatal("still logged")
	}
	if now := p.usage(t); now != cost || !strings.Contains(cost, "0.5") {
		t.Fatalf("usage was %s, is %s", cost, now)
	}
	if evs, err := p.base.QueryEvents(t.Context(), store.Filter{SandboxID: p.sb.ID, Types: []string{model.EventChatErased}, Limit: 10}); err != nil || len(evs) != 1 || evs[0].Data != chat {
		t.Fatalf("marker %+v", evs)
	}
}

func TestClearedMainChatStartsANewSession(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	p.talk(t, "main")
	other := p.chat(t, "other")
	kept := p.talk(t, other)
	p.api(t, "DELETE", "/chats/main/messages", nil, 204)
	p.api(t, "DELETE", "/chats/main/messages", nil, 204)
	p.hears(t, "/messages?chat=main", "/runs?chat=main")
	if said := p.said(t, other); len(said) != 1 {
		t.Fatalf("the other chat lost %v", said)
	}
	r, how := p.sayIn(t, "main", "hello again")
	if how != "new" || r.ResumeOf != "" || r.Session != "" {
		t.Fatalf("after clearing: %s %+v", how, r)
	}
	if r, how := p.sayIn(t, other, "go on"); how != "resumed" || r.ResumeOf != kept.ID {
		t.Fatalf("the other chat: %s %+v", how, r)
	}
}

func TestKeyedAnswerAfterDeletionHasNoText(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, "x")
	send := func() (model.Run, string) {
		resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k",
			map[string]string{"text": confidential, "chat": chat}, map[string]string{"Idempotency-Key": "k"})
		var m struct{ Run model.Run }
		if err := json.Unmarshal(body, &m); err != nil || resp.StatusCode != 202 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
		return m.Run, string(body)
	}
	r, _ := send()
	p.api(t, "POST", "/runs/"+r.ID+"/cancel", nil, 200)
	p.api(t, "DELETE", "/chats/"+chat, nil, 204)
	if again, body := send(); again.ID != r.ID || strings.Contains(body, confidential) {
		t.Fatalf("retry: %s", body)
	}
	if p.logged(t) {
		t.Fatal("still logged")
	}
}

// A message sent while its chat is deleted is either before it (the deletion is refused) or refused.
func TestDeleteChatRacesAMessage(t *testing.T) {
	p := newRound2Pod(t)
	for i := range 40 {
		chat := p.chat(t, fmt.Sprint(i))
		codes := make([]int, 2)
		var wg sync.WaitGroup
		wg.Go(func() {
			resp, _ := call(t, "DELETE", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/chats/"+chat, "t0k", nil, nil)
			codes[0] = resp.StatusCode
		})
		wg.Go(func() {
			resp, _ := call(t, "POST", p.s.platform.URL+"/v1/sandboxes/"+p.sb.ID+"/messages", "t0k", map[string]string{"text": confidential, "chat": chat}, nil)
			codes[1] = resp.StatusCode
		})
		wg.Wait()
		first := codes[0] == 204 && codes[1] == 404
		second := codes[0] == 409 && codes[1] == 202
		if !first && !second {
			t.Fatalf("round %d: delete %d, message %d", i, codes[0], codes[1])
		}
		runs, err := p.s.orch.Store.ListRuns(t.Context(), p.sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range runs {
			if first && r.ChatID == chat {
				t.Fatalf("round %d: %+v in a deleted chat", i, r)
			}
		}
	}
}

func TestDeleteSandboxKeepsOrErasesItsConversations(t *testing.T) {
	for _, tc := range []struct {
		query  string
		erased bool
	}{{"", false}, {"?conversation=keep", false}, {"?conversation=delete", true}} {
		t.Run(tc.query, func(t *testing.T) {
			p := newRound2Pod(t)
			p.claim(t)
			p.end(t, model.Run{ID: p.runID}, "s-main")
			p.talk(t, "main")
			p.talk(t, p.chat(t, "x"))
			cost := p.usage(t)
			p.api(t, "DELETE", "?conversation=all", nil, 400)
			// The cluster refuses, the request is over, and the reconciler finishes both deletions.
			p.s.rt.SetFailDelete(errors.New("refused"))
			p.api(t, "DELETE", tc.query, nil, 502)
			p.s.rt.SetFailDelete(nil)
			p.s.orch.Reconcile(t.Context())
			p.s.orch.Reconcile(t.Context())
			p.api(t, "GET", "", nil, 404)
			if now := p.usage(t); now != cost {
				t.Fatalf("usage was %s, is %s", cost, now)
			}
			if p.logged(t) == tc.erased {
				t.Fatalf("erased %v, still logged %v", tc.erased, !tc.erased)
			}
		})
	}
}

// Another tenant's chat is not found under a sandbox of one's own, and stays.
func TestChatOfAnotherTenantIsNotErased(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, "x")
	p.talk(t, chat)
	resp, body := call(t, "POST", p.s.platform.URL+"/v1/sandboxes", "t0k", map[string]any{"name": "other", "slug": "backend-dev", "owner": "bob"}, nil)
	var sb model.Sandbox
	if err := json.Unmarshal(body, &sb); err != nil || resp.StatusCode != 201 {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	for _, path := range []string{"/chats/" + chat, "/chats/" + chat + "/messages"} {
		if resp, body := call(t, "DELETE", p.s.platform.URL+"/v1/sandboxes/"+sb.ID+path, "t0k", nil, nil); resp.StatusCode != 404 {
			t.Fatalf("%s: %d %s", path, resp.StatusCode, body)
		}
	}
	if said := p.said(t, chat); len(said) != 1 {
		t.Fatalf("said %v", said)
	}
}
