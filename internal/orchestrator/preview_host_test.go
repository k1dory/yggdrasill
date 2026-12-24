package orchestrator

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

func previewSandbox(t *testing.T, o *Orchestrator, id, name, tenant, owner string) *model.Sandbox {
	t.Helper()
	now := time.Now()
	sb := &model.Sandbox{ID: id, Name: name, Slug: "dev", Tenant: tenant, Owner: owner, Status: model.StatusSleeping, CreatedAt: now, LastActivity: now}
	if err := o.Store.CreateSandbox(context.Background(), sb); err != nil {
		t.Fatal(err)
	}
	return sb
}

func previewOrchestrator() *Orchestrator {
	return New(store.NewMemory(), NewFakeRuntime(), nil, events.New(), Config{PreviewDomain: "pv.test"}, nil)
}

// The owner is a field the client fills in: a tenant naming another's owner does not get, or
// block, the other's preview host.
func TestPreviewHostIsNotTheOwnersToTake(t *testing.T) {
	ctx := context.Background()
	o := previewOrchestrator()
	theirs := previewSandbox(t, o, "sb_1", "shop", "bob", "alice")
	mine := previewSandbox(t, o, "sb_2", "shop", "alice", "alice")
	a, err := o.SetPreview(ctx, theirs.ID, 3000, "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := o.SetPreview(ctx, mine.ID, 3000, "")
	if err != nil {
		t.Fatalf("the tenant's own sandbox: %v", err)
	}
	if a.Preview.Host == b.Preview.Host {
		t.Fatalf("one host for two tenants: %s", a.Preview.Host)
	}
	for _, sb := range []*model.Sandbox{a, b} {
		if got, err := o.Store.SandboxByPreviewHost(ctx, sb.Preview.Host); err != nil || got.ID != sb.ID {
			t.Fatalf("%s leads to %+v, %v", sb.Preview.Host, got, err)
		}
	}
}

// a-b + c and a + b-c were one host. A host is one DNS label of at most 63 characters, under the
// longest name as well.
func TestPreviewHostsAreDistinctLabels(t *testing.T) {
	o := previewOrchestrator()
	long := strings.Repeat("a", 63)
	seen := map[string]string{}
	for _, sb := range []*model.Sandbox{
		{ID: "sb_1", Name: "a-b", Owner: "c"},
		{ID: "sb_2", Name: "a", Owner: "b-c"},
		{ID: "sb_3", Name: long, Owner: "alice@example.com"},
		{ID: "sb_4", Name: long[:62] + "b", Owner: "alice@example.com"},
		{ID: "sb_5", Name: strings.Repeat("a-", 31) + "a", Owner: "alice"},
	} {
		host := o.PreviewHost(sb)
		label, ok := strings.CutSuffix(host, ".pv.test")
		if !ok || !slugRe.MatchString(label) || strings.HasSuffix(label, "-") {
			t.Errorf("%s: %q is not a DNS label (%d characters)", sb.ID, label, len(label))
		}
		if other := seen[host]; other != "" {
			t.Errorf("%s and %s share %s", other, sb.ID, host)
		}
		seen[host] = sb.ID
	}
}

// A preview opened before hosts came from the id keeps its address while it is open; under
// another preview domain, or closed and opened again, it gets the present one.
func TestPreviewKeepsTheHostItWasGiven(t *testing.T) {
	ctx := context.Background()
	o := previewOrchestrator()
	sb := previewSandbox(t, o, "sb_old", "shop", "acme", "alice")
	sb.Preview = &model.Preview{Port: 3000, Access: model.AccessMembers, Host: "shop-alice.pv.test"}
	if err := o.Store.UpdateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	set := func(port int, access string) *model.Preview {
		t.Helper()
		got, err := o.SetPreview(ctx, sb.ID, port, access)
		if err != nil {
			t.Fatal(err)
		}
		return got.Preview
	}
	if p := set(3001, model.AccessSSO); p.Host != "shop-alice.pv.test" || p.Port != 3001 || p.Access != model.AccessSSO {
		t.Fatalf("an open preview: %+v", p)
	}
	set(0, "")
	if p := set(3001, ""); p.Host != o.PreviewHost(sb) {
		t.Fatalf("opened again: %+v", p)
	}
	o.Cfg.PreviewDomain = "other.test"
	if p := set(3001, ""); p.Host != o.PreviewHost(sb) || !strings.HasSuffix(p.Host, ".other.test") {
		t.Fatalf("another domain: %+v", p)
	}
}

// Sandboxes of one name and owner opening previews at once all get one, each its own.
func TestPreviewHostsOpenedAtOnce(t *testing.T) {
	ctx := context.Background()
	o := previewOrchestrator()
	const n = 16
	hosts, errs := make([]string, n), make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		sb := previewSandbox(t, o, "sb_"+string(rune('a'+i)), "shop", []string{"alice", "bob"}[i%2], "alice")
		wg.Go(func() {
			got, err := o.SetPreview(ctx, sb.ID, 3000, "")
			if errs[i] = err; err == nil {
				hosts[i] = got.Preview.Host
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, h := range hosts {
		if seen[h] {
			t.Fatalf("%s given twice", h)
		}
		seen[h] = true
	}
}
