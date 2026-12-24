package store

import (
	"slices"
	"testing"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

func toErase(t *testing.T, s Store, sandboxID string) (out []string) {
	t.Helper()
	list, err := s.AgentErasures(t.Context(), sandboxID, 100)
	mustDo(t, err)
	for _, a := range list {
		out = append(out, a.Kind+" "+a.Name)
	}
	slices.Sort(out)
	return out
}

func attached(names ...string) string {
	for i, n := range names {
		names[i] = "/workspace/" + n
	}
	return harness.WithAttachments("look", names)
}

func sayIn(t *testing.T, s Store, sandboxID, run, text string) {
	t.Helper()
	mustDo(t, s.AppendEvent(t.Context(), &model.Event{SandboxID: sandboxID, RunID: run, Type: model.EventInput, Data: text, At: time.Now()}))
}

// A deleted conversation leaves its sessions and the attachments only its messages name to the
// runner; what another conversation uses stays.
func TestErasedChatLeavesItsAgentFilesToTheRunner(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-af1")
		eraseSandbox(t, s, "sb-af2")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_af1", SandboxID: "sb-af1", CreatedAt: time.Now()}, 10))
		for _, r := range []struct{ sb, id, chat, session, task string }{
			{"sb-af1", "run_af1", "chat_af1", "s-first", attached("uploads/own.txt", "uploads/shared.txt", "repo/main.go") + "\n\n" + attached("uploads/second.txt")},
			{"sb-af1", "run_af2", "chat_af1", "s-second", "plain"},
			{"sb-af1", "run_af3", "chat_af1", "s-second", "resumed"},
			{"sb-af1", "run_af4", "", "s-main", "compare with uploads/shared.txt"},
			{"sb-af2", "run_af5", "", "s-first", attached("uploads/own.txt")},
		} {
			run := eraseRun(r.sb, r.id, r.chat, model.RunDone)
			run.Session, run.Task = r.session, r.task
			mustDo(t, s.CreateRun(ctx, run))
		}
		sayIn(t, s, "sb-af1", "run_af2", attached("uploads/later.txt", "uploads/kept-by-input.txt"))
		sayIn(t, s, "sb-af1", "run_af4", attached("uploads/kept-by-input.txt"))
		if has, err := s.HasAgentErasures(ctx, "sb-af1"); has || err != nil {
			t.Fatalf("before: %v %v", has, err)
		}
		if _, err := s.EraseChat(ctx, "sb-af1", "chat_af1", true); err != nil {
			t.Fatal(err)
		}
		eraseAll(t, s, Erasure{"sb-af1", "chat_af1"}, 100)
		if has, err := s.HasAgentErasures(ctx, "sb-af1"); !has || err != nil {
			t.Fatalf("after: %v %v", has, err)
		}
		want := []string{"file uploads/later.txt", "file uploads/own.txt", "file uploads/second.txt", "session s-first", "session s-second"}
		if got := toErase(t, s, "sb-af1"); !slices.Equal(got, want) {
			t.Fatalf("to erase %q\nwant     %q", got, want)
		}
		if got := toErase(t, s, "sb-af2"); len(got) != 0 {
			t.Fatalf("another sandbox: %q", got)
		}
		// Acknowledged by the wrong sandbox: nothing. By its own: gone, also the second time.
		list, _ := s.AgentErasures(ctx, "sb-af1", 1)
		mustDo(t, s.AgentErased(ctx, "sb-af2", list[0].ID))
		if got := toErase(t, s, "sb-af1"); len(got) != 5 {
			t.Fatalf("another sandbox acknowledged it: %q", got)
		}
		mustDo(t, s.AgentErased(ctx, "sb-af1", list[0].ID))
		mustDo(t, s.AgentErased(ctx, "sb-af1", list[0].ID))
		if got := toErase(t, s, "sb-af1"); len(got) != 4 {
			t.Fatalf("acknowledged, still %q", got)
		}
		// The conversation that shared the file goes too: now it is nobody's.
		if _, err := s.EraseChat(ctx, "sb-af1", "", false); err != nil {
			t.Fatal(err)
		}
		if got := toErase(t, s, "sb-af1"); !slices.Contains(got, "file uploads/kept-by-input.txt") || !slices.Contains(got, "session s-main") {
			t.Fatalf("after the other one: %q", got)
		}
		// The volume goes with the sandbox.
		mustDo(t, s.DeleteSandbox(ctx, "sb-af1"))
		if has, _ := s.HasAgentErasures(ctx, "sb-af1"); has {
			t.Fatal("left after the sandbox")
		}
	})
}

// A cancelled run may name its session after its conversation was deleted.
func TestSessionNamedAfterTheDeletionIsErasedToo(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-af3")
		for _, id := range []string{"run_af6", "run_af7"} {
			run := eraseRun("sb-af3", id, "", model.RunCancelled)
			run.Session = ""
			mustDo(t, s.CreateRun(ctx, run))
		}
		if _, err := s.EraseChat(ctx, "sb-af3", "", false); err != nil {
			t.Fatal(err)
		}
		if got := toErase(t, s, "sb-af3"); len(got) != 0 {
			t.Fatalf("no session yet: %q", got)
		}
		if _, err := s.AppendRunOutput(ctx, &OutputBatch{SandboxID: "sb-af3", RunID: "run_af6", Lines: []OutputLine{{Data: secret, Session: "s-late"}}}); err != nil {
			t.Fatal(err)
		}
		mustDo(t, s.SetRunSession(ctx, "run_af7", "s-later"))
		if got := toErase(t, s, "sb-af3"); !slices.Equal(got, []string{"session s-late", "session s-later"}) {
			t.Fatalf("to erase %q", got)
		}
		if left := traces(t, s, "sb-af3"); len(left) != 0 {
			t.Fatalf("shown again: %q", left)
		}
	})
}

func TestFileWrittenAnewIsNotErased(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-af4")
		if was, err := s.KeepFile(ctx, "sb-af4", "uploads/a.txt"); was || err != nil {
			t.Fatalf("nothing to keep: %v %v", was, err)
		}
		mustDo(t, s.EraseFile(ctx, "sb-af4", "uploads/a.txt"))
		mustDo(t, s.EraseFile(ctx, "sb-af4", "uploads/a.txt"))
		mustDo(t, s.EraseFile(ctx, "sb-gone", "uploads/a.txt"))
		if got := toErase(t, s, "sb-af4"); !slices.Equal(got, []string{"file uploads/a.txt"}) {
			t.Fatalf("to erase %q", got)
		}
		if was, err := s.KeepFile(ctx, "sb-af4", "uploads/a.txt"); !was || err != nil {
			t.Fatalf("keep: %v %v", was, err)
		}
		if got := toErase(t, s, "sb-af4"); len(got) != 0 {
			t.Fatalf("still %q", got)
		}
	})
}

// A session that a run of another conversation goes on with is that conversation's too.
func TestSharedSessionStaysUntilNobodyHasIt(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		eraseSandbox(t, s, "sb-af5")
		mustDo(t, s.CreateChat(ctx, &model.Chat{ID: "chat_af5", SandboxID: "sb-af5", CreatedAt: time.Now()}, 10))
		for id, chat := range map[string]string{"run_af8": "chat_af5", "run_af9": ""} {
			run := eraseRun("sb-af5", id, chat, model.RunDone)
			run.Session = "s-shared"
			mustDo(t, s.CreateRun(ctx, run))
		}
		if _, err := s.EraseChat(ctx, "sb-af5", "chat_af5", true); err != nil {
			t.Fatal(err)
		}
		if got := toErase(t, s, "sb-af5"); len(got) != 0 {
			t.Fatalf("the main chat still has it: %q", got)
		}
		if _, err := s.EraseChat(ctx, "sb-af5", "", false); err != nil {
			t.Fatal(err)
		}
		if got := toErase(t, s, "sb-af5"); !slices.Equal(got, []string{"session s-shared"}) {
			t.Fatalf("nobody has it: %q", got)
		}
	})
}
