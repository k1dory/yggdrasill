package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

func (p *round2Pod) erasures(t *testing.T) (list []model.AgentErasure) {
	t.Helper()
	resp, body := call(t, "GET", p.s.gateway.URL+"/agent/erasures", "", nil, p.headers())
	var a struct {
		Erasures []model.AgentErasure `json:"erasures"`
	}
	if err := json.Unmarshal(body, &a); err != nil || resp.StatusCode != 200 || a.Erasures == nil {
		t.Fatalf("erasures: %d %s", resp.StatusCode, body)
	}
	return a.Erasures
}

// ask polls for a run as a runner that can do what can says.
func (p *round2Pod) ask(t *testing.T, can ...string) (int, model.Run) {
	t.Helper()
	req, _ := http.NewRequest("GET", p.s.gateway.URL+"/agent/runs/next?wait=1s", nil)
	for k, v := range p.headers() {
		req.Header.Set(k, v)
	}
	for _, c := range can {
		req.Header.Add("X-Runner-Can", c)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r model.Run
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r
}

// The runner of the sandbox, and nobody else, learns what a deleted conversation left; it erases that
// before it gets a run. A runner of an older release gets its runs as before.
func TestDeletedChatIsErasedFromTheVolumeBeforeTheNextRun(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	chat := p.chat(t, "x")
	r, _ := p.sayIn(t, chat, harness.WithAttachments("look", []string{"/workspace/uploads/a.txt"}))
	p.runID = r.ID
	p.claim(t)
	p.end(t, r, "s-of-the-deleted")
	if got := p.erasures(t); len(got) != 0 {
		t.Fatalf("before the deletion: %+v", got)
	}
	p.api(t, "DELETE", "/chats/"+chat, nil, 204)
	for _, path := range []string{"", "/chats", "/runs", "/messages?raw=true"} {
		if body := string(p.api(t, "GET", path, nil, 200)); strings.Contains(body, "s-of-the-deleted") || strings.Contains(body, "a.txt") {
			t.Fatalf("GET %s: %s", path, body)
		}
	}
	list := p.erasures(t)
	var names []string
	for _, a := range list {
		names = append(names, a.Kind+" "+a.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"file uploads/a.txt", "session s-of-the-deleted"}) {
		t.Fatalf("to erase %q", names)
	}

	next, _ := p.sayIn(t, "main", "go on")
	start := time.Now()
	if code, _ := p.ask(t, "switch-model", "erase-files"); code != 204 || time.Since(start) > 900*time.Millisecond {
		t.Fatalf("a run before the erasure: %d after %s", code, time.Since(start))
	}
	for _, a := range list {
		for range 2 {
			if resp, body := call(t, "DELETE", fmt.Sprintf("%s/agent/erasures/%d", p.s.gateway.URL, a.ID), "", nil, p.headers()); resp.StatusCode != 204 {
				t.Fatalf("acknowledge: %d %s", resp.StatusCode, body)
			}
		}
	}
	if resp, _ := call(t, "DELETE", p.s.gateway.URL+"/agent/erasures/x", "", nil, p.headers()); resp.StatusCode != 400 {
		t.Fatalf("no number: %d", resp.StatusCode)
	}
	if code, r := p.ask(t, "switch-model", "erase-files"); code != 200 || r.ID != next.ID {
		t.Fatalf("after the erasure: %d %+v", code, r)
	}
}

func TestOlderRunnerGetsRunsAndWhatIsToBeErasedWaits(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	p.api(t, "DELETE", "/chats/main/messages", nil, 204)
	next, _ := p.sayIn(t, "main", "hello again")
	if code, r := p.ask(t, "switch-model"); code != 200 || r.ID != next.ID {
		t.Fatalf("an older runner: %d %+v", code, r)
	}
	if got := p.erasures(t); len(got) != 1 {
		t.Fatalf("waiting for a newer runner: %+v", got)
	}
}

func TestDeletingAChatWakesNoSandbox(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	p.api(t, "POST", "/sleep", nil, 200)
	p.s.orch.Reconcile(t.Context())
	p.api(t, "DELETE", "/chats/main/messages", nil, 204)
	p.s.orch.Reconcile(t.Context())
	sb, err := p.base.GetSandbox(t.Context(), p.sb.ID)
	if err != nil || sb.Status != model.StatusSleeping && sb.Status != model.StatusStopping {
		t.Fatalf("%+v %v", sb, err)
	}
	if has, err := p.base.HasAgentErasures(t.Context(), p.sb.ID); !has || err != nil {
		t.Fatalf("nothing left for the next start: %v %v", has, err)
	}
}

// A file uploaded again under the name of a deleted one is a new file. If it never got there, the
// old one is still to be erased.
func TestUploadUnderADeletedNameStays(t *testing.T) {
	p := newRound2Pod(t)
	p.claim(t)
	p.end(t, model.Run{ID: p.runID}, "s-main")
	for _, ok := range []bool{false, true} {
		if err := p.base.EraseFile(t.Context(), p.sb.ID, "uploads/a.txt"); err != nil {
			t.Fatal(err)
		}
		res := make(chan error, 1)
		go func() {
			_, err := p.s.orch.FS(t.Context(), p.sb.ID, model.FSRequest{Op: model.FSWrite, Path: "uploads/a.txt"}, false, 10*time.Second)
			res <- err
		}()
		var req model.FSRequest
		for end := time.Now().Add(10 * time.Second); req.ID == "" && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			evs, _ := p.s.orch.PendingFS(t.Context(), p.sb.ID, 0)
			if len(evs) > 0 {
				_ = json.Unmarshal([]byte(evs[len(evs)-1].Data), &req)
			}
		}
		if got := p.erasures(t); slices.ContainsFunc(got, func(a model.AgentErasure) bool { return a.Kind == model.EraseFile }) {
			t.Fatalf("while it is written: %+v", got)
		}
		if resp, body := call(t, "POST", p.s.gateway.URL+"/agent/fs/results", "", model.FSResult{Request: req.ID, OK: ok, Error: map[bool]string{false: "disk full"}[ok]}, p.headers()); resp.StatusCode != 204 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
		if err := <-res; err != nil {
			t.Fatal(err)
		}
		if got := slices.ContainsFunc(p.erasures(t), func(a model.AgentErasure) bool { return a.Kind == model.EraseFile }); got == ok {
			t.Fatalf("written %v, still to be erased %v", ok, got)
		}
	}
}
