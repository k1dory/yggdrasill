package store

import (
	"errors"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

func serviceSandbox(t *testing.T, st Store, id string) {
	t.Helper()
	if err := st.CreateSandbox(t.Context(), &model.Sandbox{ID: id, Name: id, Slug: "s", Tenant: "acme", Owner: "a", Status: model.StatusRunning,
		CreatedAt: time.Now(), LastActivity: time.Now().Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
}

func TestServicesOfASandbox(t *testing.T) {
	bothStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		serviceSandbox(t, st, "sb_1")
		serviceSandbox(t, st, "sb_2")
		put := func(sb, name, command string, port int) (*model.Service, bool, error) {
			return st.PutService(ctx, sb, model.Service{Name: name, Command: command, Workdir: ".", Port: port}, nil, 2)
		}
		web, created, err := put("sb_1", "web", "run", 3000)
		if err != nil || !created || web.Revision == 0 || web.CreatedAt.IsZero() {
			t.Fatalf("%+v %v %v", web, created, err)
		}
		if again, created, err := put("sb_1", "web", "run", 3000); err != nil || created || again.Revision != web.Revision {
			t.Fatalf("the same again: %+v %v %v", again, created, err)
		}
		if _, _, err := put("sb_1", "api", "run", 3000); !errors.Is(err, ErrPortTaken) {
			t.Fatalf("one port, two services: %v", err)
		}
		if _, _, err := put("sb_2", "web", "run", 3000); err != nil {
			t.Fatalf("the same in another sandbox: %v", err)
		}
		if _, _, err := put("sb_1", "api", "run", 3001); err != nil {
			t.Fatal(err)
		}
		if _, _, err := put("sb_1", "third", "run", 3002); !errors.Is(err, ErrTooMany) {
			t.Fatalf("over the limit: %v", err)
		}
		if _, _, err := put("sb_none", "web", "run", 3000); !errors.Is(err, ErrNotFound) {
			t.Fatalf("no sandbox: %v", err)
		}

		report := func(instance int, rev int64, state model.ServiceState) error {
			return st.ReportService(ctx, "sb_1", "web", instance, model.ServiceReport{Revision: rev, State: state, Error: "e", Restarts: 4, Log: "log"})
		}
		if err := report(7, web.Revision, model.ServiceFailed); err != nil {
			t.Fatal(err)
		}
		if s, err := st.GetService(ctx, "sb_1", "web"); err != nil || s.State != model.ServiceFailed || s.Instance != 7 || s.Log != "log" || s.Error != "e" || s.Restarts != 4 {
			t.Fatalf("%+v %v", s, err)
		}
		if all, err := st.ListServices(ctx, "sb_1"); err != nil || len(all) != 2 || all[0].Name != "api" || all[1].Log != "" || all[1].State != model.ServiceFailed {
			t.Fatalf("%+v %v", all, err)
		}
		if err := report(6, web.Revision, model.ServiceRunning); !errors.Is(err, ErrConflict) {
			t.Fatalf("the report of an earlier pod: %v", err)
		}
		// The same body starts a failed one again; what was said of the old one is gone and no
		// longer accepted.
		again, created, err := put("sb_1", "web", "run", 3000)
		if err != nil || created || again.Revision <= web.Revision || again.State != "" || again.Log != "" || again.Instance != 0 || !again.CreatedAt.Equal(web.CreatedAt) && again.CreatedAt.Sub(web.CreatedAt).Abs() > time.Millisecond {
			t.Fatalf("%+v %v %v", again, created, err)
		}
		if err := report(7, web.Revision, model.ServiceRunning); !errors.Is(err, ErrConflict) {
			t.Fatalf("a report about the replaced one: %v", err)
		}
		if err := st.DeleteService(ctx, "sb_1", "web"); err != nil {
			t.Fatal(err)
		}
		if err := st.DeleteService(ctx, "sb_1", "web"); !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted twice: %v", err)
		}
		if err := report(7, again.Revision, model.ServiceRunning); !errors.Is(err, ErrNotFound) {
			t.Fatalf("a report about a deleted one: %v", err)
		}
		if s, created, err := put("sb_1", "web", "run", 3000); err != nil || !created || s.Revision <= again.Revision {
			t.Fatalf("declared again: %+v %v %v", s, created, err)
		}

		if n, err := st.ServicesRunner(ctx, "sb_1"); err != nil || n != 0 {
			t.Fatal(n, err)
		}
		for _, n := range []int{5, 4} {
			if err := st.SeeServicesRunner(ctx, "sb_1", n); err != nil {
				t.Fatal(err)
			}
		}
		if n, err := st.ServicesRunner(ctx, "sb_1"); err != nil || n != 5 {
			t.Fatal(n, err)
		}
		if err := st.DeleteSandbox(ctx, "sb_1"); err != nil {
			t.Fatal(err)
		}
		if all, err := st.ListServices(ctx, "sb_1"); err != nil || len(all) != 0 {
			t.Fatalf("left behind: %+v %v", all, err)
		}
	})
}

// What a service sends out is no activity of the sandbox; what a run sends is, and in a sandbox
// without services every request is, as before.
func TestEgressOfAServiceKeepsNoSandboxAwake(t *testing.T) {
	bothStores(t, func(t *testing.T, st Store) {
		ctx := t.Context()
		serviceSandbox(t, st, "sb_1")
		touched := func() bool {
			t.Helper()
			before, err := st.GetSandbox(ctx, "sb_1")
			if err != nil {
				t.Fatal(err)
			}
			if err := st.TouchSandboxByEgress(ctx, "sb_1", before.LastActivity.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			after, err := st.GetSandbox(ctx, "sb_1")
			if err != nil {
				t.Fatal(err)
			}
			return after.LastActivity.After(before.LastActivity)
		}
		if !touched() {
			t.Error("without services")
		}
		if _, _, err := st.PutService(ctx, "sb_1", model.Service{Name: "web", Command: "run", Workdir: ".", Port: 3000}, nil, 3); err != nil {
			t.Fatal(err)
		}
		if touched() {
			t.Error("a service alone keeps the sandbox awake")
		}
		if err := st.CreateRun(ctx, &model.Run{ID: "run_1", SandboxID: "sb_1", Status: model.RunRunning, CreatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if !touched() {
			t.Error("during a run")
		}
	})
}
