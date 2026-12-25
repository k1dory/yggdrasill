package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

const secret = "said-in-confidence"

func eraseSandbox(t *testing.T, s Store, id string) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := s.CreateSandbox(t.Context(), &model.Sandbox{ID: id, Name: id, Slug: "dev", Owner: "alice", Tenant: "acme", Status: model.StatusRunning, CreatedAt: now, LastActivity: now}); err != nil {
		t.Fatal(err)
	}
}

func eraseRun(sb, id, chat string, status model.RunStatus) *model.Run {
	return &model.Run{ID: id, SandboxID: sb, Tenant: "acme", Slug: "dev", ChatID: chat, Task: secret, Session: "s-" + id, Status: status,
		Usage: model.Usage{InputTokens: 7, CostUSD: 0.5}, CreatedAt: time.Now().UTC()}
}

func eraseEvents(t *testing.T, s Store, sb, run, typ string, n int) {
	t.Helper()
	for range n {
		if err := s.AppendEvent(t.Context(), &model.Event{SandboxID: sb, Tenant: "acme", Slug: "dev", RunID: run, Type: typ, Data: secret, At: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
}

func eraseAll(t *testing.T, s Store, e Erasure, batch int) (steps int) {
	t.Helper()
	for {
		steps++
		done, err := s.EraseStep(t.Context(), e, batch)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			return steps
		}
	}
}

// traces is what is left of the secret in the sandbox's runs, events and draft.
func traces(t *testing.T, s Store, sb string) (out []string) {
	t.Helper()
	runs, err := s.ListRuns(t.Context(), sb)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if strings.Contains(r.Task, secret) || r.ErasedAt != nil && r.Session != "" {
			out = append(out, "run "+r.ID)
		}
	}
	evs, err := s.ListEvents(t.Context(), sb, 0, 10000)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range evs {
		if strings.Contains(e.Data, secret) {
			out = append(out, fmt.Sprintf("event %d %s of %s", e.ID, e.Type, e.RunID))
		}
	}
	switch s := s.(type) {
	case *Memory:
		for id, d := range s.partials {
			if d.SandboxID == sb && strings.Contains(d.Text, secret) {
				out = append(out, "draft of "+id)
			}
		}
	case *Postgres:
		var n int
		if err := s.pool.QueryRow(t.Context(), `SELECT count(*) FROM run_partials WHERE sandbox_id=$1 AND strpos(text, $2) > 0`, sb, secret).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			out = append(out, "draft")
		}
	}
	return out
}

func mustDo(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestEraseChatInBatchesLeavesTheRest(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-er1")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_er1", SandboxID: "sb-er1", Title: secret, CreatedAt: time.Now()}, 10))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er1", "run_er1", "chat_er1", model.RunRunning)))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er1", "run_er1m", "", model.RunDone)))
		eraseEvents(t, s, "sb-er1", "run_er1", model.EventRunOutput, 25)
		eraseEvents(t, s, "sb-er1", "run_er1", model.EventEgressOK, 2)
		eraseEvents(t, s, "sb-er1", "run_er1m", model.EventRunOutput, 3)
		eraseEvents(t, s, "sb-er1", "", model.EventStatus, 1)
		mustDo(t, s.PutRunPartial(ctx, &RunPartial{SandboxID: "sb-er1", RunID: "run_er1", MessageKey: "m", Text: secret}, 0))

		var active *ActiveRunError
		if _, err := s.EraseChat(ctx, "sb-er1", "chat_er1", true); !errors.Is(err, ErrConflict) || !errors.As(err, &active) || active.RunID != "run_er1" {
			t.Fatalf("while it runs: %v", err)
		}
		if _, err := s.SettleRunWithEvents(ctx, Settle{RunID: "run_er1", From: []model.RunStatus{model.RunRunning}, To: model.RunDone, FinishedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.EraseChat(ctx, "sb-other", "chat_er1", true); !errors.Is(err, ErrNotFound) {
			t.Fatalf("of another sandbox: %v", err)
		}
		if _, err := s.EraseChat(ctx, "sb-er1", "chat_er1", true); err != nil {
			t.Fatal(err)
		}
		// Cut short here, it is found again and goes on where it stopped.
		if done, err := s.EraseStep(ctx, Erasure{"sb-er1", "chat_er1"}, 10); done || err != nil {
			t.Fatalf("first step: %v %v", done, err)
		}
		pending, err := s.PendingErasures(ctx, 100)
		if err != nil || len(pending) != 1 || pending[0] != (Erasure{"sb-er1", "chat_er1"}) {
			t.Fatalf("pending %v %v", pending, err)
		}
		if n := eraseAll(t, s, pending[0], 10); n != 2 {
			t.Fatalf("%d more steps for 17 events by 10", n)
		}
		if pending, _ := s.PendingErasures(ctx, 100); len(pending) != 0 {
			t.Fatalf("still pending %v", pending)
		}
		// The main chat (its run and 3 lines) and the status event are untouched.
		if left := traces(t, s, "sb-er1"); len(left) != 5 {
			t.Fatalf("left %v", left)
		}
		r, err := s.GetRun(ctx, "run_er1")
		if err != nil || r.ErasedAt == nil || r.Task != "" || r.Session != "" || r.Usage.InputTokens != 7 || r.Usage.CostUSD != 0.5 || r.Status != model.RunDone {
			t.Fatalf("run %+v %v", r, err)
		}
		if evs, _ := s.QueryEvents(ctx, Filter{SandboxID: "sb-er1", Types: []string{model.EventEgressOK}, Limit: 10}); len(evs) != 2 || evs[0].Data != "{}" {
			t.Fatalf("gateway decisions %+v", evs)
		}
		if chats, _ := s.ListChats(ctx, "sb-er1"); len(chats) != 0 {
			t.Fatalf("chats %+v", chats)
		}
		if _, err := s.GetChat(ctx, "sb-er1", "chat_er1"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("get: %v", err)
		}
		if _, err := s.RenameChat(ctx, "sb-er1", "chat_er1", "x"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("rename: %v", err)
		}
		if evs, err := s.EraseChat(ctx, "sb-er1", "chat_er1", true); err != nil || evs != nil {
			t.Fatalf("again: %v %v", evs, err)
		}
	})
}

// What the runner of a cancelled run still sends after the deletion costs, and says nothing.
func TestLateOutputOfAnErasedRunKeepsOnlyItsUsage(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-er2")
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er2", "run_er2", "", model.RunCancelled)))
		if _, err := s.EraseChat(ctx, "sb-er2", "", false); err != nil {
			t.Fatal(err)
		}
		eraseAll(t, s, Erasure{"sb-er2", ""}, 100)
		b := &OutputBatch{SandboxID: "sb-er2", RunID: "run_er2", BatchID: "late", Lines: []OutputLine{
			{Data: secret, MessageKey: "m", Session: "late"}, {Data: secret, Usage: &model.Usage{InputTokens: 5}}}}
		for i, want := range []OutputResult{{Accepted: 2}, {Skipped: 2}} {
			res, err := s.AppendRunOutput(ctx, b)
			if err != nil || res.Accepted != want.Accepted || res.Skipped != want.Skipped {
				t.Fatalf("send %d: %+v %v", i, res, err)
			}
		}
		if err := s.PutRunPartial(ctx, &RunPartial{SandboxID: "sb-er2", RunID: "run_er2", MessageKey: "n", Text: secret}, 0); !errors.Is(err, ErrConflict) {
			t.Fatalf("draft: %v", err)
		}
		mustDo(t, s.SetRunSession(ctx, "run_er2", "late"))
		eraseEvents(t, s, "sb-er2", "run_er2", model.EventRunOutput, 1)
		if left := traces(t, s, "sb-er2"); len(left) != 0 {
			t.Fatalf("left %v", left)
		}
		if r, _ := s.GetRun(ctx, "run_er2"); r.Usage.InputTokens != 12 {
			t.Fatalf("usage %+v", r.Usage)
		}
	})
}

// A new run is refused in a deleted chat, and takes nothing of an erased one it would continue.
func TestRunsAfterAnErasedConversation(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-er3")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_er3", SandboxID: "sb-er3", CreatedAt: time.Now()}, 10))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er3", "run_er3", "", model.RunDone)))
		for _, c := range []string{"", "chat_er3"} {
			if _, err := s.EraseChat(ctx, "sb-er3", c, c != ""); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.CreateRun(ctx, eraseRun("sb-er3", "run_er3a", "chat_er3", model.RunQueued)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("in the deleted chat: %v", err)
		}
		resume := eraseRun("sb-er3", "run_er3b", "", model.RunQueued)
		resume.ResumeOf, resume.Mode = "run_er3", model.RunResume
		if err := s.CreateRun(ctx, resume); !errors.Is(err, ErrNotFound) {
			t.Fatalf("resume of the erased run: %v", err)
		}
		next := eraseRun("sb-er3", "run_er3c", "", model.RunQueued)
		next.ResumeOf, next.Mode = "run_er3", model.RunMessage
		mustDo(t, s.CreateRun(ctx, next))
		if r, _ := s.GetRun(ctx, "run_er3c"); r.ResumeOf != "" || r.Session != "" || r.Task != secret {
			t.Fatalf("the next message: %+v", r)
		}
	})
}

func TestStoredAnswersLoseTheErasedText(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-er4")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_er4", SandboxID: "sb-er4", Title: secret, CreatedAt: time.Now()}, 10))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er4", "run_er4", "chat_er4", model.RunDone)))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er4", "run_er4m", "", model.RunDone)))
		pre := "acme|POST /v1/sandboxes/sb-er4/"
		answers := map[string]string{
			pre + "messages|k": `{"run":{"id":"run_er4","task":"` + secret + `"},"delivery":"new","files":["` + secret + `"]}`,
			pre + "runs|k":     `{"id":"run_er4","task":"` + secret + `","session":"s"}`,
			pre + "chats|k":    `{"id":"chat_er4","title":"` + secret + `"}`,
			pre + "runs|main":  `{"id":"run_er4m","task":"` + secret + `"}`,
		}
		put := func(suffix string) {
			for k, body := range answers {
				res, _, err := s.ReserveIdempotent(ctx, k+suffix, "h")
				if err != nil {
					t.Fatal(err)
				}
				mustDo(t, s.PutIdempotent(ctx, &Idempotent{Key: k + suffix, BodyHash: "h", Status: 201, Body: []byte(body), Token: res.Token}))
			}
		}
		put("-before")
		if _, err := s.EraseChat(ctx, "sb-er4", "chat_er4", true); err != nil {
			t.Fatal(err)
		}
		eraseAll(t, s, Erasure{"sb-er4", "chat_er4"}, 100)
		put("-after") // the answer of a slow request, stored after the deletion
		for k := range answers {
			for _, suffix := range []string{"-before", "-after"} {
				rec, err := s.GetIdempotent(ctx, k+suffix)
				if err != nil || rec.Status != 201 || !json.Valid(rec.Body) {
					t.Fatalf("%s: %+v %v", k+suffix, rec, err)
				}
				if kept := strings.Contains(string(rec.Body), secret); kept != strings.HasSuffix(k, "|main") {
					t.Fatalf("%s: %s", k+suffix, rec.Body)
				}
			}
		}
	})
}

func TestDeletedSandboxTakesItsConversationsOnlyWhenAsked(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		for _, erase := range []bool{false, true} {
			sb := fmt.Sprintf("sb-er5-%v", erase)
			eraseSandbox(t, s, sb)
			mustDo(t, s.CreateRun(ctx, eraseRun(sb, "run_"+sb, "", model.RunDone)))
			eraseEvents(t, s, sb, "run_"+sb, model.EventRunOutput, 3)
			eraseEvents(t, s, sb, "", model.EventFSResult, 1)
			// A wish left by a delete that failed is taken back; one of a delete under way is not.
			mustDo(t, s.WantSandboxErasure(ctx, sb, true))
			mustDo(t, s.WantSandboxErasure(ctx, sb, false))
			if erase {
				mustDo(t, s.WantSandboxErasure(ctx, sb, true))
				if _, err := s.EraseStep(ctx, Erasure{sb, EveryChat}, 100); err != nil || len(traces(t, s, sb)) != 5 {
					t.Fatalf("erased before the sandbox was gone: %v", err)
				}
			}
			mustDo(t, s.DeleteSandbox(ctx, sb))
			pending, err := s.PendingErasures(ctx, 100)
			if err != nil || len(pending) != map[bool]int{true: 1}[erase] {
				t.Fatalf("erase %v: pending %v %v", erase, pending, err)
			}
			for _, e := range pending {
				eraseAll(t, s, e, 2)
			}
			if left := traces(t, s, sb); len(left) != map[bool]int{false: 5}[erase] {
				t.Fatalf("erase %v: left %v", erase, left)
			}
			err = s.CreateRun(ctx, eraseRun(sb, "run_late_"+sb, "", model.RunQueued))
			if errors.Is(err, ErrNotFound) != erase {
				t.Fatalf("erase %v: a late run: %v", erase, err)
			}
		}
	})
}

// Whatever the order, a run is before the deletion (which is then refused) or refused, and output
// and drafts never outlive it.
func TestErasureRacesNewRunsAndOutput(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := context.Background()
		eraseSandbox(t, s, "sb-er6")
		erased, refused := 0, 0
		for i := range 30 {
			chat, old, next := fmt.Sprintf("chat_er6_%d", i), fmt.Sprintf("run_er6_%d", i), fmt.Sprintf("run_er6n_%d", i)
			mustDo(t, s.CreateChat(ctx, &model.Chat{ID: chat, SandboxID: "sb-er6", CreatedAt: time.Now()}, 1000))
			mustDo(t, s.CreateRun(ctx, eraseRun("sb-er6", old, chat, model.RunCancelled)))
			var wg sync.WaitGroup
			var eraseErr, runErr error
			start := make(chan struct{})
			for _, f := range []func(){
				func() { _, eraseErr = s.EraseChat(ctx, "sb-er6", chat, true) },
				func() {
					r := eraseRun("sb-er6", next, chat, model.RunQueued)
					r.ResumeOf, r.Mode = old, model.RunMessage
					runErr = s.CreateRun(ctx, r)
				},
				func() {
					for j := range 5 {
						if _, err := s.AppendRunOutput(ctx, &OutputBatch{SandboxID: "sb-er6", RunID: old, BatchID: fmt.Sprint(j), Lines: []OutputLine{{Data: secret, MessageKey: "m"}}}); err != nil {
							t.Errorf("output: %v", err)
						}
					}
				},
				func() {
					_ = s.PutRunPartial(ctx, &RunPartial{SandboxID: "sb-er6", RunID: old, MessageKey: "d", Text: secret}, 0)
				},
			} {
				wg.Go(func() { <-start; f() })
			}
			close(start)
			wg.Wait()
			switch {
			case eraseErr == nil && errors.Is(runErr, ErrNotFound):
				erased++
			case errors.Is(eraseErr, ErrConflict) && runErr == nil:
				refused++
				if _, err := s.SettleRunWithEvents(ctx, Settle{RunID: next, From: []model.RunStatus{model.RunQueued}, To: model.RunCancelled, FinishedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
				if _, err := s.EraseChat(ctx, "sb-er6", chat, true); err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatalf("deletion: %v, run: %v", eraseErr, runErr)
			}
			eraseAll(t, s, Erasure{"sb-er6", chat}, 3)
			if left := traces(t, s, "sb-er6"); len(left) != 0 {
				t.Fatalf("round %d: left %v", i, left)
			}
		}
		t.Logf("deleted first %d, run first %d", erased, refused)
	})
}

// What a deleted sandbox left is erased later, once, and by the tenant it is still known to have had.
func TestConversationsOfADeletedSandboxAreErasedLater(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		const sb, silent = "sb-er7", "sb-er7-silent" // silent: nothing was said in it
		for _, id := range []string{sb, silent} {
			eraseSandbox(t, s, id)
			mustDo(t, s.AppendEvent(ctx, &model.Event{SandboxID: id, Tenant: "acme", Slug: "dev", Type: model.EventStatus, Data: "running", At: time.Now()}))
		}
		run := eraseRun(sb, "run_er7", "", model.RunDone)
		run.Settings = &model.TurnSettings{Instructions: secret, Permissions: &model.TurnPermissions{DenyTools: []string{secret}}}
		mustDo(t, s.CreateRun(ctx, run))
		eraseEvents(t, s, sb, "run_er7", model.EventRunOutput, 3)
		for _, id := range []string{sb, "sb-er7-never"} {
			if _, err := s.EraseDeletedSandbox(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Fatalf("%s: erase: %v", id, err)
			}
			if _, err := s.DeletedSandboxTenant(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Fatalf("%s: tenant: %v", id, err)
			}
		}
		// Notes of keyed messages: said, not said, and the one of another sandbox.
		notes := map[string]string{}
		for key, note := range map[string]string{
			"acme|POST /v1/sandboxes/" + sb + "/messages|said":     `{"run":"run_er7","how":"input","files":["uploads/` + secret + `"]}`,
			"acme|POST /v1/sandboxes/" + sb + "/messages|unsaid":   `{"run":"","how":"","files":["uploads/` + secret + `"]}`,
			"acme|POST /v1/sandboxes/" + silent + "/messages|kept": `{"run":"","how":"","files":["uploads/` + secret + `"]}`,
		} {
			res, _, err := s.ReserveIdempotent(ctx, key, "h")
			mustDo(t, err)
			mustDo(t, s.NoteKeyedSaid(ctx, res.Seed, note))
			notes[key] = res.Seed
		}
		for _, id := range []string{sb, silent} {
			mustDo(t, s.DeleteSandbox(ctx, id))
			if tenant, err := s.DeletedSandboxTenant(ctx, id); err != nil || tenant != "acme" {
				t.Fatalf("%s: tenant %q %v", id, tenant, err)
			}
		}
		if left := traces(t, s, sb); len(left) != 4 {
			t.Fatalf("before: %v", left)
		}
		evs, err := s.EraseDeletedSandbox(ctx, sb)
		if err != nil || len(evs) != 1 || evs[0].Type != model.EventChatErased || evs[0].Tenant != "acme" || evs[0].Slug != "dev" {
			t.Fatalf("erase: %+v %v", evs, err)
		}
		if evs, err := s.EraseDeletedSandbox(ctx, sb); err != nil || evs != nil {
			t.Fatalf("again, unfinished: %+v %v", evs, err)
		}
		if n := eraseAll(t, s, Erasure{sb, EveryChat}, 2); n != 2 {
			t.Fatalf("%d steps for 3 events by 2", n)
		}
		if evs, err := s.EraseDeletedSandbox(ctx, sb); err != nil || evs != nil {
			t.Fatalf("again, done: %+v %v", evs, err)
		}
		if left := traces(t, s, sb); len(left) != 0 {
			t.Fatalf("left %v", left)
		}
		if r, err := s.GetRun(ctx, "run_er7"); err != nil || r.Usage.InputTokens != 7 || r.Usage.CostUSD != 0.5 || r.Status != model.RunDone || r.Settings != nil {
			t.Fatalf("run %+v %v", r, err)
		}
		for key, seed := range notes {
			_, note, err := s.KeyedResult(ctx, seed)
			mustDo(t, err)
			if kept := strings.Contains(note, secret); kept != strings.HasSuffix(key, "|kept") {
				t.Fatalf("%s: %s", key, note)
			}
			if strings.HasSuffix(key, "|said") && saidRun(note) != "run_er7" {
				t.Fatalf("the delivery is forgotten: %s", note)
			}
		}
		if _, err := s.EraseDeletedSandbox(ctx, silent); err != nil {
			t.Fatalf("a silent sandbox: %v", err)
		}
	})
}

// The notes of a chat go with it, those of another one stay.
func TestNotesOfAnErasedChatLoseTheirFiles(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-er8")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_er8", SandboxID: "sb-er8", CreatedAt: time.Now()}, 10))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er8", "run_er8", "chat_er8", model.RunDone)))
		mustDo(t, s.CreateRun(ctx, eraseRun("sb-er8", "run_er8m", "", model.RunDone)))
		seeds := map[string]string{}
		for _, run := range []string{"run_er8", "run_er8m"} {
			res, _, err := s.ReserveIdempotent(ctx, "acme|POST /v1/sandboxes/sb-er8/messages|"+run, "h")
			mustDo(t, err)
			mustDo(t, s.NoteKeyedSaid(ctx, res.Seed, `{"run":"`+run+`","how":"new","files":["uploads/`+secret+`"]}`))
			seeds[run] = res.Seed
		}
		if _, err := s.EraseChat(ctx, "sb-er8", "chat_er8", true); err != nil {
			t.Fatal(err)
		}
		eraseAll(t, s, Erasure{"sb-er8", "chat_er8"}, 100)
		for run, seed := range seeds {
			_, note, err := s.KeyedResult(ctx, seed)
			if err != nil || saidRun(note) != run || strings.Contains(note, secret) != (run == "run_er8m") {
				t.Fatalf("%s: %s %v", run, note, err)
			}
		}
	})
}
