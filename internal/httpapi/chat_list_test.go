package httpapi

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"testing"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

func (p *round2Pod) chatList(t *testing.T, query string) (page ChatPage) {
	t.Helper()
	resp, out := call(t, "GET", p.s.platform.URL+"/v1/chats"+query, "t0k", nil, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("GET /v1/chats%s: %d %s", query, resp.StatusCode, out)
	}
	_ = json.Unmarshal(out, &page)
	return page
}

// wantChats compares "chat state pending waiting" of the whole list.
func (p *round2Pod) wantChats(t *testing.T, step string, want ...string) {
	t.Helper()
	var got []string
	for _, c := range p.chatList(t, "").Chats {
		got = append(got, fmt.Sprintf("%s %s %q %d", c.ID, c.State, c.PendingRequest, c.Waiting))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s:\n got %q\nwant %q", step, got, want)
	}
}

func TestTheListOfChatsFollowsThem(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		p.wantChats(t, "claimed", `main working "" 0`)
		ask := func(id string) string {
			return `{"type":"acp.request","title":"\"request\":{\"request_id\":\"fake\"","request":{"request_id":"` + id + `","kind":"permission"}}`
		}
		resolved := func(id string) string {
			return `{"type":"acp.request_resolved","request_id":"` + id + `","outcome":"allow_once","by":"user"}`
		}
		p.postAsRunner(t, "b1", ask("r1")+"\n"+ask("r2")+"\n")
		p.wantChats(t, "asked twice", `main waiting_person "r1" 0`)
		p.postAsRunner(t, "b2", resolved("r1")+"\n")
		p.wantChats(t, "one answered", `main waiting_person "r2" 0`)
		p.postAsRunner(t, "b3", resolved("r2")+"\n")
		p.wantChats(t, "both answered", `main working "" 0`)

		other := p.chat(t, "Other")
		p.wantChats(t, "opened", other+` idle "" 0`, `main working "" 0`)
		p.post1(t, fields{"text": "hi", "chat": other})
		p.wantChats(t, "said", other+` queued "" 1`, `main working "" 0`)
		p.finish(t, 204)
		p.wantChats(t, "main ended", `main idle "" 0`, other+` queued "" 1`)
		r := p.takeRun(t)
		p.wantChats(t, "claimed the other", other+` working "" 0`, `main idle "" 0`)
		p.runID = r.ID
		p.postAsRunner(t, "b4", ask("r3")+"\n")
		p.wantChats(t, "the other asks", other+` waiting_person "r3" 0`, `main idle "" 0`)

		c := p.chatList(t, "").Chats[0]
		if c.SandboxID != p.sb.ID || c.Title != "Other" || c.LastRun == nil || c.LastRun.ID != r.ID || c.LastRun.Status != model.RunRunning {
			t.Fatalf("%+v", c)
		}
		// The pod is lost with the question open: nobody works on it and nobody waits for the answer.
		p.s.rt.LosePod(p.sb.ID)
		p.s.orch.Reconcile(t.Context())
		p.wantChats(t, "pod lost", other+` error "" 0`, `main idle "" 0`)

		p.api(t, "DELETE", "/chats/"+other, nil, 204)
		p.wantChats(t, "deleted", `main idle "" 0`)
	})
}

// A run left as running in a sandbox that is not up is nobody's work, also before the reconciler
// has settled it.
func TestAChatOfASandboxThatIsNotUpDoesNotWork(t *testing.T) {
	for status, want := range map[model.SandboxStatus]string{
		model.StatusRunning: model.ChatWaitingPerson, model.StatusStopping: model.ChatWaitingPerson,
		model.StatusError: model.ChatError, model.StatusSleeping: model.ChatError, model.StatusWaking: model.ChatError,
	} {
		c := model.ChatState{PendingRequest: "r1", LastRun: &model.ChatRun{Status: model.RunRunning}}
		if c.Settle(status, true, false); c.State != want || (c.PendingRequest == "") != (want == model.ChatError) {
			t.Errorf("%s: %+v, want %s", status, c, want)
		}
	}
}

// The list spans the sandboxes of the owner, comes in pages, and wakes and touches no sandbox.
func TestTheListOfChatsIsPagedAndWakesNothing(t *testing.T) {
	onBothStores(t, "acp", func(t *testing.T, p *round2Pod) {
		p.finish(t, 204)
		var want []string
		for i := range 7 {
			want = append(want, p.chat(t, fmt.Sprint(i)))
		}
		resp, out := call(t, "POST", p.s.platform.URL+"/v1/sandboxes", "t0k", map[string]any{"name": "second", "slug": "backend-dev", "owner": "bob", "tenant": "alice"}, nil)
		if resp.StatusCode != 201 {
			t.Fatalf("%d %s", resp.StatusCode, out)
		}
		if _, err := p.s.orch.Sleep(t.Context(), p.sb.ID, false); err != nil {
			t.Fatal(err)
		}
		before, err := p.s.orch.Store.GetSandbox(t.Context(), p.sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		cursor := ""
		for range 10 {
			page := p.chatList(t, "?owner=alice&limit=3&cursor="+url.QueryEscape(cursor))
			for _, c := range page.Chats {
				got = append(got, c.ID)
			}
			if cursor = page.NextCursor; cursor == "" {
				break
			}
		}
		slices.Reverse(want)
		if want = append(want, orchestrator.MainChat); !slices.Equal(got, want) {
			t.Fatalf("got %q\nwant %q", got, want)
		}
		if n := len(p.chatList(t, "").Chats); n != 9 {
			t.Fatalf("%d chats of both owners, want 9", n)
		}
		after, err := p.s.orch.Store.GetSandbox(t.Context(), p.sb.ID)
		if err != nil || after.Status != model.StatusSleeping || !after.LastActivity.Equal(before.LastActivity) || after.Revision != before.Revision {
			t.Fatalf("before %+v\nafter %+v %v", before, after, err)
		}
		for _, bad := range []string{"cursor=x", "limit=0", "limit=201"} {
			if resp, out := call(t, "GET", p.s.platform.URL+"/v1/chats?"+bad, "t0k", nil, nil); resp.StatusCode != 400 {
				t.Errorf("%s: %d %s", bad, resp.StatusCode, out)
			}
		}
	})
}
