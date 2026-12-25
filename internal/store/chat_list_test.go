package store

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func chatsNow(t *testing.T, s Store, f ChatFilter) (out []string) {
	t.Helper()
	cs, err := s.QueryChats(t.Context(), f)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cs {
		last := ""
		if c.LastRun != nil {
			last = c.LastRun.ID
		}
		out = append(out, strings.TrimSpace(fmt.Sprintf("%s/%s %s %s", c.SandboxID, c.ID, c.State, last)))
	}
	return out
}

// Both stores tell the same, and the rows a replica of an older release writes are in the list: the
// triggers keep it, not the code.
func TestTheListOfChatsOfAnOlderReplica(t *testing.T) {
	p := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	at := time.Now().UTC().Truncate(time.Second)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := p.pool.Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	want := func(step string, want ...string) {
		t.Helper()
		if got := chatsNow(t, p, ChatFilter{Tenant: "acme"}); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: %q, want %q", step, got, want)
		}
	}
	round2Run(t, p, "a")
	round2Run(t, p, "b")
	exec(`UPDATE runs SET created_at=$1 WHERE id='a'`, at)
	exec(`INSERT INTO chats (id, sandbox_id, title, created_at) VALUES ('c1', 'dl-a', 'One', $1)`, at.Add(time.Minute))
	want("a chat", "dl-a/c1 idle", "dl-b/ queued b", "dl-a/ queued a")
	exec(`UPDATE runs SET status='running', started_at=$1 WHERE id='a'`, at.Add(2*time.Minute))
	want("a claim", "dl-a/ working a", "dl-a/c1 idle", "dl-b/ queued b")
	exec(`INSERT INTO runs (id, sandbox_id, tenant, slug, task, status, created_at, chat_id) VALUES ('r2', 'dl-a', 'acme', 'dev', 't', 'queued', $1, 'c1')`, at.Add(3*time.Minute))
	want("a run", "dl-a/c1 queued r2", "dl-a/ working a", "dl-b/ queued b")
	exec(`INSERT INTO events (sandbox_id, run_id, type, data, at) VALUES ('dl-a', 'a', 'input', 'x', $1)`, at.Add(4*time.Minute))
	want("a message to the run", "dl-a/ working a", "dl-a/c1 queued r2", "dl-b/ queued b")
	exec(`UPDATE runs SET status='failed', finished_at=$1 WHERE id='a'`, at.Add(5*time.Minute))
	want("a failure", "dl-a/ error a", "dl-a/c1 queued r2", "dl-b/ queued b")
	exec(`UPDATE runs SET task='', erased_at=now() WHERE id='a'`)
	want("erased", "dl-a/ idle", "dl-a/c1 queued r2", "dl-b/ queued b")
	exec(`UPDATE sandboxes SET owner='eve', tenant='other' WHERE id='dl-b'`)
	want("moved", "dl-a/ idle", "dl-a/c1 queued r2")
	if got := chatsNow(t, p, ChatFilter{Owner: "eve"}); len(got) != 1 {
		t.Fatalf("eve's: %q", got)
	}
	exec(`UPDATE chats SET title='', erased_at=now() WHERE id='c1'`)
	want("deleted", "dl-a/ idle")

	// What was there before the step is listed as the triggers would have it.
	all := chatsNow(t, p, ChatFilter{})
	exec(`DROP TABLE chat_activity`)
	exec(`DELETE FROM schema_migrations WHERE version=24`)
	if err := migrate(t.Context(), p.pool); err != nil {
		t.Fatal(err)
	}
	if got := chatsNow(t, p, ChatFilter{}); len(got) != 2 || !sameSet(got, all) {
		t.Fatalf("after the step: %q, want %q", got, all)
	}
	exec(`DELETE FROM sandboxes WHERE id='dl-a'`)
	want("the sandbox is gone")
}

func sameSet(a, b []string) bool {
	in := map[string]bool{}
	for _, s := range a {
		in[s] = true
	}
	for _, s := range b {
		if !in[s] {
			return false
		}
	}
	return len(a) == len(b)
}

// The transactions of a chat's runs write runs and events in every order; the list must not make
// two of them wait for each other.
func TestTheListOfChatsAddsNoDeadlock(t *testing.T) {
	p := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	for i := range 4 {
		round2Run(t, p, fmt.Sprint("d", i))
		if _, err := p.pool.Exec(t.Context(), `INSERT INTO runs (id, sandbox_id, tenant, slug, task, status, created_at) SELECT $1, 'dl-d0', 'acme', 'dev', 't', 'queued', now()`, fmt.Sprint("same", i)); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := range 60 {
				status := []string{"queued", "running"}[i%2]
				event := fmt.Sprintf(`INSERT INTO events (sandbox_id, run_id, type, data, at) VALUES ('dl-d0', 'same%d', 'input', 'x', now())`, w)
				run := fmt.Sprintf(`UPDATE runs SET status='%s', started_at=now() WHERE id='same%d'`, status, w)
				if w%2 == 1 {
					event, run = run, event
				}
				if _, err := p.pool.Exec(context.Background(), "BEGIN; "+event+"; "+run+"; COMMIT"); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
}

// A page of 10 000 chats is read along an index, from the start and from the middle.
func TestTheListOfChatsReadsAPageOnly(t *testing.T) {
	p := reviewOpenPostgres(t, reviewPostgresURL(t, false))
	exec := func(sql string) {
		t.Helper()
		if _, err := p.pool.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO sandboxes (id, name, slug, owner, tenant, status, last_activity, created_at)
		SELECT 'sb'||i, 'n'||i, 'dev', 'o'||i%20, 't'||i%2, 'running', now(), now() - i * interval '1 hour' FROM generate_series(1, 200) i`)
	exec(`INSERT INTO chats (id, sandbox_id, title, created_at) SELECT 'chat'||i, 'sb'||(1 + i%200), 'c', now() - i * interval '1 minute' FROM generate_series(1, 9800) i`)
	exec(`INSERT INTO runs (id, sandbox_id, tenant, slug, task, status, created_at, chat_id)
		SELECT 'run'||i||'_'||n, 'sb'||(1 + i%200), 't', 'dev', 't', CASE WHEN n = 5 AND i%200 = 0 THEN 'running' ELSE 'done' END, now() - i * interval '1 minute' + n * interval '1 second', 'chat'||i
		FROM generate_series(1, 9800) i, generate_series(1, 5) n`)
	exec(`INSERT INTO messages (id, sandbox_id, chat_id, run_id, state) SELECT 'msg'||i, 'sb'||(1 + i%200), 'chat'||i, 'run'||i||'_5', CASE WHEN i%200 = 0 THEN 'waiting' ELSE 'taken' END FROM generate_series(1, 9800) i`)
	exec(`INSERT INTO events (sandbox_id, run_id, type, data) SELECT 'sb1', 'run'||(200 * (1 + i%49))||'_5', 'run.output', CASE WHEN i%100 = 0 THEN '{"type":"acp.request","request":{"request_id":"r'||i||'"}}' ELSE '{"type":"acp.message"}' END FROM generate_series(1, 20000) i`)
	exec(`ANALYZE`)
	page, err := p.QueryChats(t.Context(), ChatFilter{Owner: "o1", Tenant: "t1", Limit: 400})
	if err != nil || len(page) != 400 {
		t.Fatalf("%d %v", len(page), err)
	}
	rows, err := p.pool.Query(t.Context(), `EXPLAIN `+requestsSQL, []string{"run200_5", "run400_5"})
	if err != nil {
		t.Fatal(err)
	}
	if lines, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil || !strings.Contains(strings.Join(lines, " "), "events_requests") {
		t.Fatalf("the open requests are read by %q %v", lines, err)
	}
	for name, f := range map[string]ChatFilter{
		"owner": {Tenant: "t1", Owner: "o1"}, "tenant": {Tenant: "t1"}, "all": {}, "owner from the middle": {Tenant: "t1", Owner: "o1", Cursor: ChatCursor(page[399])},
	} {
		f.Limit = 51
		sql, args := chatListQuery(f)
		rows, err := p.pool.Query(t.Context(), `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) `+sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []byte
		for rows.Next() {
			if err := rows.Scan(&plan); err != nil {
				t.Fatal(err)
			}
		}
		if rows.Err() != nil {
			t.Fatal(rows.Err())
		}
		var out []struct {
			Plan map[string]any `json:"Plan"`
			Time float64        `json:"Execution Time"`
		}
		if err := json.Unmarshal(plan, &out); err != nil {
			t.Fatal(err)
		}
		var walk func(n map[string]any, depth int)
		walk = func(n map[string]any, depth int) {
			rows, loops := n["Actual Rows"].(float64), n["Actual Loops"].(float64)
			if skipped, ok := n["Rows Removed by Filter"].(float64); ok {
				rows += skipped
			}
			t.Logf("%s: %s%v %v %v rows=%v loops=%v", name, strings.Repeat("  ", depth), n["Node Type"], n["Relation Name"], n["Index Name"], rows, loops)
			if n["Relation Name"] == "chat_activity" && (n["Node Type"] == "Seq Scan" || rows*loops > 200) {
				t.Errorf("%s: chat_activity is read by %v, %v rows", name, n["Node Type"], rows*loops)
			}
			if n["Node Type"] == "Seq Scan" && n["Relation Name"] != "sandboxes" {
				t.Errorf("%s: %v is read whole", name, n["Relation Name"])
			}
			for _, sub := range append([]any{}, asList(n["Plans"])...) {
				walk(sub.(map[string]any), depth+1)
			}
		}
		walk(out[0].Plan, 0)
		t.Logf("%s: %.2f ms, %v+%v buffers", name, out[0].Time, out[0].Plan["Shared Hit Blocks"], out[0].Plan["Shared Read Blocks"])
	}
}

func asList(v any) []any { l, _ := v.([]any); return l }
