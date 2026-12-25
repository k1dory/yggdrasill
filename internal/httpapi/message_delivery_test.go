package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"

	"github.com/jackc/pgx/v5"
)

// A message sent under an Idempotency-Key is delivered once, and its retry is told so, whatever
// became of the first attempt: how it reaches the agent is recorded in the transaction that delivers it.

const (
	deliverInput  = "input"         // to a run in progress
	deliverAppend = "queued-append" // to the task of a run still queued
	deliverNew    = "new-run"

	deliveredText = "deploy it"
)

// deliveryStack is a control plane on st with a running sandbox and, but for deliverNew, a run for the
// message to join.
func deliveryStack(t *testing.T, st store.Store, mode string) *stack {
	t.Helper()
	s := newStack(t)
	s.orch.Store = st
	if mode == deliverInput {
		s.orch.Cfg.DefaultHarnessInput = "stream-json"
	}
	return s
}

func deliverySandbox(t *testing.T, st store.Store, mode string) string {
	t.Helper()
	ctx, now := t.Context(), time.Now().UTC().Truncate(time.Microsecond)
	sb := &model.Sandbox{ID: "sb_delivery", Name: "d", Slug: "backend-dev", Owner: "alice", Tenant: "alice", Status: model.StatusRunning, CreatedAt: now, LastActivity: now}
	if err := st.CreateSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	if mode == deliverNew {
		return sb.ID
	}
	run := &model.Run{ID: "run_delivery", SandboxID: sb.ID, Tenant: sb.Tenant, Slug: sb.Slug, Task: "first", Status: model.RunQueued, CreatedAt: now}
	if err := st.CreateRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if mode == deliverInput {
		if _, err := st.ClaimRun(ctx, run.ID, now, "", store.RunStamp{}); err != nil {
			t.Fatal(err)
		}
	}
	return sb.ID
}

func deliverySend(ctx context.Context, s *stack, sandboxID string) (code int, m MessageResponse, err error) {
	req, _ := http.NewRequestWithContext(ctx, "POST", s.platform.URL+"/v1/sandboxes/"+sandboxID+"/messages", strings.NewReader(`{"text":"`+deliveredText+`"}`))
	req.Header.Set("Authorization", "Bearer alice-tok")
	req.Header.Set("Idempotency-Key", "one-message")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, m, err
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(&m)
	return resp.StatusCode, m, nil
}

// deliveryRetry repeats the request at once on every stack, each until it is answered.
func deliveryRetry(t *testing.T, sandboxID string, stacks ...*stack) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	got := make([]MessageResponse, len(stacks))
	for i, s := range stacks {
		wg.Go(func() {
			for {
				code, m, err := deliverySend(ctx, s, sandboxID)
				if err == nil && code == http.StatusConflict { // another attempt is at it
					time.Sleep(20 * time.Millisecond)
					continue
				}
				if err != nil || code != http.StatusAccepted || m.Run == nil {
					t.Errorf("retry %d: %d %+v %v", i, code, m, err)
					return
				}
				got[i] = m
				return
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for i, m := range got {
		if m.Run.ID != got[0].Run.ID || m.Delivery != got[0].Delivery {
			t.Errorf("retry %d was told %s %s, another one %s %s", i, m.Run.ID, m.Delivery, got[0].Run.ID, got[0].Delivery)
		}
	}
}

func deliveredTimes(t *testing.T, st store.Store, sandboxID string) int {
	t.Helper()
	runs, err := st.ListRuns(t.Context(), sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, r := range runs {
		n += strings.Count(r.Task, deliveredText)
	}
	evs, err := st.QueryEvents(t.Context(), store.Filter{SandboxID: sandboxID, Types: []string{model.EventInput}, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range evs {
		n += strings.Count(e.Data, deliveredText)
	}
	return n
}

// The attempt dies once the message is delivered: before anything else is written, or before its
// answer is stored.
func TestMessageIsDeliveredOnceWhenTheAttemptDies(t *testing.T) {
	for _, mode := range []string{deliverInput, deliverAppend, deliverNew} {
		for _, noted := range []bool{false, true} {
			name := mode + "/before the record"
			if noted {
				name = mode + "/before the answer"
			}
			t.Run("memory/"+name, func(t *testing.T) {
				_, fs, age := idemFaults(t)
				s, id := deliveryStack(t, fs, mode), deliverySandbox(t, fs, mode)
				fs.putDown.Store(true)
				fs.notesDown.Store(!noted)
				if _, _, err := deliverySend(t.Context(), s, id); err != nil {
					t.Fatal(err)
				}
				fs.putDown.Store(false)
				fs.notesDown.Store(false)
				age()
				deliveryRetry(t, id, s)
				if n := deliveredTimes(t, fs, id); n != 1 {
					t.Fatalf("delivered %d times", n)
				}
			})
			t.Run("postgres/"+name, func(t *testing.T) {
				dsn := reviewPostgresURL(t)
				st := openReviewPostgres(t, dsn)
				s, id := deliveryStack(t, st, mode), deliverySandbox(t, st, mode)
				refused := "NEW.status <> OLD.status"
				if !noted {
					refused += ` OR NEW.said <> OLD.said`
				}
				deliverySQL(t, dsn, `CREATE FUNCTION test_dies() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture: the attempt died'; END $$;
					CREATE TRIGGER test_dies BEFORE UPDATE ON idempotency FOR EACH ROW WHEN (`+refused+`) EXECUTE FUNCTION test_dies()`)
				if _, _, err := deliverySend(t.Context(), s, id); err != nil {
					t.Fatal(err)
				}
				deliverySQL(t, dsn, `DROP TRIGGER test_dies ON idempotency;
					UPDATE idempotency SET created_at = created_at - interval '3 minutes'`)
				deliveryRetry(t, id, s, deliveryStack(t, openReviewPostgres(t, dsn), mode))
				if n := deliveredTimes(t, st, id); n != 1 {
					t.Fatalf("delivered %d times", n)
				}
			})
		}
	}
}

// The client hangs up while the delivery commits: the control plane gives up on the statement, the
// database does not (the trigger outlives the cancel request), and the retries are there before the commit.
func TestMessageIsDeliveredOnceWhenTheClientHangsUpDuringTheCommit(t *testing.T) {
	for mode, on := range map[string]string{
		deliverInput:  "INSERT ON events",
		deliverAppend: "UPDATE OF task ON runs",
		deliverNew:    "INSERT ON runs",
	} {
		t.Run(mode, func(t *testing.T) {
			dsn := reviewPostgresURL(t)
			st := openReviewPostgres(t, dsn)
			s, id := deliveryStack(t, st, mode), deliverySandbox(t, st, mode)
			when := ""
			if mode == deliverInput {
				when = "WHEN (NEW.type = 'input')"
			}
			deliverySQL(t, dsn, `CREATE SEQUENCE test_commits;
				CREATE FUNCTION test_slow_commit() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN
					IF nextval('test_commits') = 1 THEN
						BEGIN
							PERFORM pg_sleep(20);
						EXCEPTION WHEN query_canceled THEN
							PERFORM pg_sleep(1);
						END;
					END IF;
					RETURN NULL;
				END $$;
				CREATE CONSTRAINT TRIGGER test_slow_commit AFTER `+on+` DEFERRABLE INITIALLY DEFERRED
					FOR EACH ROW `+when+` EXECUTE FUNCTION test_slow_commit()`)
			ctx, hangUp := context.WithCancel(t.Context())
			defer hangUp()
			gone := make(chan error, 1)
			go func() { _, _, err := deliverySend(ctx, s, id); gone <- err }()
			conn := deliveryConn(t, dsn)
			round2WaitFor(t, func() bool {
				var committing bool
				if err := conn.QueryRow(t.Context(), `SELECT is_called FROM test_commits`).Scan(&committing); err != nil {
					t.Fatal(err)
				}
				return committing
			})
			hangUp()
			if err := <-gone; err == nil {
				t.Fatal("the first attempt was answered before the client hung up")
			}
			deliveryRetry(t, id, s, deliveryStack(t, openReviewPostgres(t, dsn), mode))
			if n := deliveredTimes(t, st, id); n != 1 {
				t.Fatalf("delivered %d times", n)
			}
		})
	}
}

// Two replicas on one database get the same request at the same time, several times each.
func TestMessageIsDeliveredOnceByTwoReplicas(t *testing.T) {
	for _, mode := range []string{deliverInput, deliverAppend, deliverNew} {
		t.Run(mode, func(t *testing.T) {
			dsn := reviewPostgresURL(t)
			st := openReviewPostgres(t, dsn)
			a, b := deliveryStack(t, st, mode), deliveryStack(t, openReviewPostgres(t, dsn), mode)
			id := deliverySandbox(t, st, mode)
			deliveryRetry(t, id, a, b, a, b, a, b)
			if n := deliveredTimes(t, st, id); n != 1 {
				t.Fatalf("delivered %d times", n)
			}
		})
	}
}

func deliveryConn(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

func deliverySQL(t *testing.T, dsn, sql string) {
	t.Helper()
	if _, err := deliveryConn(t, dsn).Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
}
