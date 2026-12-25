package store

import (
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// The settings of a run are kept as they were given, go only to a runner that follows them, and are
// erased with the conversation.
func TestSettingsOfARun(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		first := round2Run(t, s, "ts")
		want := &model.TurnSettings{Instructions: "Be <brief> & \"clear\"", Permissions: &model.TurnPermissions{Mode: "ask", AskTimeout: 5, DenyTools: []string{"Bash"}}}
		r := &model.Run{ID: first.ID + "-b", SandboxID: first.SandboxID, Tenant: first.Tenant, Slug: first.Slug, Task: "t",
			Status: model.RunQueued, CreatedAt: time.Now(), Settings: want.Clone()}
		if err := s.CreateRun(ctx, r); err != nil {
			t.Fatal(err)
		}
		r.Settings.Permissions.DenyTools[0] = "changed by the caller"
		if got, err := s.ClaimRun(ctx, r.ID, time.Now(), "", RunStamp{}); err == nil {
			t.Fatalf("claimed for a runner that does not know them: %+v", got)
		}
		if got, _ := s.GetRun(ctx, r.ID); got.Status != model.RunQueued || !got.Settings.Same(want) {
			t.Fatalf("after the refused claim: %+v %+v", got, got.Settings)
		}
		if got, err := s.ClaimRun(ctx, r.ID, time.Now(), "", RunStamp{TakesSettings: true}); err != nil || !got.Settings.Same(want) {
			t.Fatalf("claimed %+v %v", got, err)
		}
		if got, _ := s.GetRun(ctx, first.ID); got.Settings != nil {
			t.Fatalf("a run without: %+v", got.Settings)
		}
	})
}

// A replica of the release before claims a run without a word of its settings: the database does not
// let it.
func TestAnOlderReplicaDoesNotHandOutARunWithSettings(t *testing.T) {
	p := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	ctx := t.Context()
	r := round2Run(t, p, "old")
	claim := `UPDATE runs SET status='running', attempt=attempt+1 WHERE id=$1 AND status='queued'`
	if _, err := p.pool.Exec(ctx, `UPDATE runs SET settings='{"instructions":"x"}' WHERE id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := p.pool.Exec(ctx, claim, r.ID); err == nil {
		t.Fatal("claimed")
	}
	// What it erases of a conversation takes the settings along.
	if _, err := p.pool.Exec(ctx, `UPDATE runs SET task='', erased_at=now() WHERE id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := p.GetRun(ctx, r.ID); err != nil || got.Settings != nil {
		t.Fatalf("erased: %+v %v", got, err)
	}
	other := &model.Run{ID: "old-2", SandboxID: r.SandboxID, Tenant: r.Tenant, Slug: r.Slug, Task: "t", Status: model.RunQueued, CreatedAt: time.Now()}
	if err := p.CreateRun(ctx, other); err != nil {
		t.Fatal(err)
	}
	if tag, err := p.pool.Exec(ctx, claim, other.ID); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("a run without settings: %v %v", tag, err)
	}
}
