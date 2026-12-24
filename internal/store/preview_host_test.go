package store_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

// Two replicas create sandboxes of one name and owner for two tenants and open their previews at
// once: every one gets an address of its own, and the address leads back to it. One opened before
// the upgrade keeps the address it had.
func TestPostgresPreviewHostsOpenedAtOnce(t *testing.T) {
	dsn := lifecycleRound2Schema(t)
	ctx := t.Context()
	var replicas []*orchestrator.Orchestrator
	for range 2 {
		replicas = append(replicas, orchestrator.New(lifecycleRound2Open(t, dsn), orchestrator.NewFakeRuntime(), nil, events.New(), orchestrator.Config{PreviewDomain: "pv.test"}, nil))
	}
	pg := replicas[0].Store
	now := time.Now()
	sandbox := func(id, tenant string) *model.Sandbox {
		return &model.Sandbox{ID: id, Name: "shop", Slug: "dev", Tenant: tenant, Owner: "alice", Status: model.StatusSleeping, CreatedAt: now, LastActivity: now}
	}
	old := sandbox("sb_old", "alice")
	old.Preview = &model.Preview{Port: 3000, Access: model.AccessMembers, Host: "shop-alice.pv.test"}
	if err := pg.CreateSandbox(ctx, old); err != nil {
		t.Fatal(err)
	}
	const n = 12
	errs := make([]error, n+1)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			o := replicas[i%2]
			sb := sandbox(fmt.Sprintf("sb_%d", i), []string{"alice", "bob"}[i/2%2])
			if errs[i] = o.Store.CreateSandbox(ctx, sb); errs[i] != nil {
				return
			}
			got, err := o.SetPreview(ctx, sb.ID, 3000, "")
			if errs[i] = err; err != nil {
				return
			}
			if by, err := o.Store.SandboxByPreviewHost(ctx, got.Preview.Host); err != nil || by.ID != sb.ID {
				errs[i] = fmt.Errorf("%s leads to %+v: %v", got.Preview.Host, by, err)
			}
		})
	}
	wg.Go(func() { _, errs[n] = replicas[1].SetPreview(ctx, old.ID, 3001, model.AccessSSO) })
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	if by, err := pg.SandboxByPreviewHost(ctx, "shop-alice.pv.test"); err != nil || by.ID != old.ID || by.Preview.Port != 3001 {
		t.Fatalf("the address from before the upgrade: %+v %v", by, err)
	}
}
