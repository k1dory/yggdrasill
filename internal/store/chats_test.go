package store

import (
	"errors"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

func TestChatsAndWhatIsInThem(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		mainRun := round2Run(t, s, "chats")
		sb := mainRun.SandboxID
		now := time.Now().Truncate(time.Millisecond)
		if _, err := s.GetSandbox(ctx, sb); errors.Is(err, ErrNotFound) {
			if err := s.CreateSandbox(ctx, &model.Sandbox{ID: sb, Name: "c", Slug: "dev", Tenant: "acme", Owner: "alice", Status: model.StatusRunning, CreatedAt: now, LastActivity: now}); err != nil {
				t.Fatal(err)
			}
		}
		id := sb + "-chat"
		c := &model.Chat{ID: id, SandboxID: sb, Title: "a", CreatedAt: now}
		if err := s.CreateChat(ctx, c, 1); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateChat(ctx, c, 1); !errors.Is(err, ErrConflict) {
			t.Fatalf("the same id: %v", err)
		}
		if err := s.CreateChat(ctx, &model.Chat{ID: id + "2", SandboxID: sb, CreatedAt: now}, 1); !errors.Is(err, ErrTooMany) {
			t.Fatalf("over the limit: %v", err)
		}
		if err := s.CreateChat(ctx, &model.Chat{ID: id + "3", SandboxID: "none", CreatedAt: now}, 1); !errors.Is(err, ErrNotFound) {
			t.Fatalf("no sandbox: %v", err)
		}
		if _, err := s.RenameChat(ctx, sb, id, "b"); err != nil {
			t.Fatal(err)
		}
		if _, err := s.GetChat(ctx, "other", id); !errors.Is(err, ErrNotFound) {
			t.Fatalf("another sandbox's chat: %v", err)
		}
		if l, err := s.ListChats(ctx, sb); err != nil || len(l) != 1 || l[0].Title != "b" {
			t.Fatalf("chats %+v %v", l, err)
		}

		r := &model.Run{ID: sb + "-r", SandboxID: sb, Task: "t", Status: model.RunQueued, CreatedAt: now, ChatID: id}
		if err := s.CreateRun(ctx, r); err != nil {
			t.Fatal(err)
		}
		// The writer says nothing of the chat: the event is of its run's.
		for _, run := range []string{mainRun.ID, r.ID} {
			if err := s.AppendEvent(ctx, &model.Event{SandboxID: sb, RunID: run, Type: model.EventRunOutput, Data: run}); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendRunInput(ctx, &model.Event{SandboxID: sb, RunID: run, Type: model.EventInput, Data: run}, nil); err != nil {
				t.Fatal(err)
			}
		}
		if p, ok := s.(*Postgres); ok { // a replica of an older release
			if _, err := p.pool.Exec(ctx, `INSERT INTO events (sandbox_id, tenant, slug, run_id, type, data, at) VALUES ($1,'','',$2,'run.output',$2,now())`, sb, r.ID); err != nil {
				t.Fatal(err)
			}
		}
		for chat, run := range map[string]string{"": mainRun.ID, id: r.ID} {
			evs, err := s.QueryEvents(ctx, Filter{SandboxID: sb, Chat: &chat, Types: []string{model.EventRunOutput, model.EventInput}})
			if err != nil || len(evs) < 2 {
				t.Fatalf("events of %q: %+v %v", chat, evs, err)
			}
			for _, e := range evs {
				if e.RunID != run || e.ChatID != chat {
					t.Fatalf("chat %q has %+v", chat, e)
				}
			}
			runs, err := s.QueryRuns(ctx, Filter{SandboxID: sb, Chat: &chat})
			if err != nil || len(runs) != 1 || runs[0].ID != run || runs[0].ChatID != chat {
				t.Fatalf("runs of %q: %+v %v", chat, runs, err)
			}
		}
		if err := s.DeleteSandbox(ctx, sb); err != nil {
			t.Fatal(err)
		}
		if l, err := s.ListChats(ctx, sb); err != nil || len(l) != 0 {
			t.Fatalf("chats outlive the sandbox: %+v %v", l, err)
		}
	})
}
