package store

import (
	"sync"
	"testing"
	"time"
)

// Replicas that start together while a step takes long: one runs it, the others wait for that one
// and then find it recorded.
func TestPostgresOneReplicaMigratesAndTheOthersWait(t *testing.T) {
	st := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	ctx := t.Context()
	var last int
	if err := st.pool.QueryRow(ctx, `DELETE FROM schema_migrations WHERE version = (SELECT max(version) FROM schema_migrations) RETURNING version`).Scan(&last); err != nil {
		t.Fatal(err)
	}
	// The step's record cannot be written while this lock is held: the step lasts as long.
	hold, err := st.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback(ctx) //nolint:errcheck
	if _, err := hold.Exec(ctx, `LOCK TABLE schema_migrations IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	dsn := st.pool.Config().ConnString()
	errs := make([]error, 4)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			p, err := OpenPostgres(ctx, dsn)
			if errs[i] = err; err == nil {
				p.Close()
			}
		})
	}
	var migrating, waiting int
	for range 200 {
		if err := st.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE locktype='relation'), count(*) FILTER (WHERE locktype='advisory')
			FROM pg_locks WHERE NOT granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())`).Scan(&migrating, &waiting); err != nil {
			t.Fatal(err)
		}
		if migrating+waiting == len(errs) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if migrating != 1 || waiting != len(errs)-1 {
		t.Errorf("%d migrate, %d wait", migrating, waiting)
	}
	if err := hold.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("replica %d: %v", i, err)
		}
	}
	var n int
	if err := st.pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations WHERE version=$1`, last).Scan(&n); err != nil || n != 1 {
		t.Errorf("step %d recorded %d times, %v", last, n, err)
	}
}
