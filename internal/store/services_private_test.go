package store

import (
	"errors"
	"sync"
	"testing"

	"agent-sandbox/internal/model"
)

// Only an explicit false ends the flag, and it moves with the service's port.
func TestAPrivateServiceStaysSoUntilToldOtherwise(t *testing.T) {
	bothStores(t, func(t *testing.T, st Store) {
		serviceSandbox(t, st, "sb_1")
		put := func(command string, port int, private *bool) (*model.Service, error) {
			s, _, err := st.PutService(t.Context(), "sb_1", model.Service{Name: "web", Command: command, Workdir: ".", Port: port}, private, 3)
			return s, err
		}
		for i, c := range []struct {
			command string
			port    int
			private *bool
			want    bool
		}{{"a", 3000, nil, false}, {"a", 3000, new(true), true}, {"a", 3000, nil, true}, {"b", 3001, nil, true}, {"b", 3001, new(false), false}, {"c", 3001, nil, false}, {"d", 3000, new(true), true}} {
			if s, err := put(c.command, c.port, c.private); err != nil || s.Private != c.want {
				t.Fatalf("%d: %+v %v", i, s, err)
			}
		}
		preview := func(port int) error {
			sb, err := st.GetSandbox(t.Context(), "sb_1")
			if err != nil {
				t.Fatal(err)
			}
			sb.Preview = &model.Preview{Port: port, Access: model.AccessLink, Host: "h.test"}
			return st.UpdateSandbox(t.Context(), sb)
		}
		if err := preview(3000); !errors.Is(err, ErrServicePrivate) {
			t.Fatalf("a preview of it: %v", err)
		}
		if err := preview(3001); err != nil {
			t.Fatalf("a preview of another port: %v", err)
		}
		if _, err := put("d", 3001, nil); !errors.Is(err, ErrServicePrivate) {
			t.Fatalf("it moves to the preview's port: %v", err)
		}
	})
}

// A replica of an older release writes without knowing the column.
func TestAnOlderReplicaCannotShowAPrivateService(t *testing.T) {
	st := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	serviceSandbox(t, st, "sb_1")
	ctx := t.Context()
	if _, _, err := st.PutService(ctx, "sb_1", model.Service{Name: "web", Command: "a", Workdir: ".", Port: 3000}, new(true), 3); err != nil {
		t.Fatal(err)
	}
	const (
		open = `UPDATE sandboxes SET preview_port=$1, preview_access='link', preview_host='h.test' WHERE id='sb_1'`
		put  = `INSERT INTO services (sandbox_id, name, command, workdir, port, revision, created_at, updated_at)
			VALUES ('sb_1', 'web', 'b', '.', $1, nextval('service_revisions'), now(), now())
			ON CONFLICT (sandbox_id, name) DO UPDATE SET command=EXCLUDED.command, port=EXCLUDED.port, revision=EXCLUDED.revision`
	)
	if _, err := st.pool.Exec(ctx, open, 3000); !errors.Is(privateService(err), ErrServicePrivate) {
		t.Fatalf("a preview: %v", err)
	}
	if _, err := st.pool.Exec(ctx, put, 3001); err != nil {
		t.Fatal(err)
	}
	if s, err := st.GetService(ctx, "sb_1", "web"); err != nil || !s.Private || s.Port != 3001 {
		t.Fatalf("its PUT ends the flag: %+v %v", s, err)
	}
	if _, err := st.pool.Exec(ctx, open, 3000); err != nil {
		t.Fatalf("a preview of a port that is free again: %v", err)
	}
	if _, err := st.pool.Exec(ctx, put, 3000); !errors.Is(privateService(err), ErrServicePrivate) {
		t.Fatalf("its PUT on the preview's port: %v", err)
	}

	// Both at once: one of the two is refused, every time.
	for i := range 50 {
		if _, err := st.pool.Exec(ctx, `UPDATE sandboxes SET preview_port=NULL, preview_host=NULL WHERE id='sb_1'`); err != nil {
			t.Fatal(err)
		}
		if _, err := st.pool.Exec(ctx, `UPDATE services SET private=false, port=3000 WHERE sandbox_id='sb_1'`); err != nil {
			t.Fatal(err)
		}
		var shown, hidden error
		var wg sync.WaitGroup
		wg.Go(func() { _, shown = st.pool.Exec(ctx, open, 3000) })
		wg.Go(func() {
			_, hidden = st.pool.Exec(ctx, `UPDATE services SET private=true WHERE sandbox_id='sb_1'`)
		})
		wg.Wait()
		if (shown == nil) == (hidden == nil) {
			t.Fatalf("%d: preview %v, private %v", i, shown, hidden)
		}
	}
}
