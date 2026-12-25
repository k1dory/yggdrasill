package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// 429 quota_exceeded refuses the message, or the run: it is recorded nowhere and never runs, and a
// repeat under the same Idempotency-Key sends it. Once it is recorded the answer is never that 429.

func eachQuotaStore(t *testing.T, test func(t *testing.T, st store.Store)) {
	t.Run("memory", func(t *testing.T) { test(t, store.NewMemory()) })
	t.Run("postgres", func(t *testing.T) { test(t, reviewPostgres(t)) })
}

// quotaStack lets alice have awake sandboxes awake.
func quotaStack(t *testing.T, st store.Store, mode string, awake int) *stack {
	t.Helper()
	s := deliveryStack(t, st, mode)
	s.orch.Cfg.Quotas["alice"] = orchestrator.Quota{MaxAwake: awake}
	return s
}

func quotaSandbox(t *testing.T, st store.Store, id string, status model.SandboxStatus) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := st.CreateSandbox(t.Context(), &model.Sandbox{ID: id, Name: id, Slug: "backend-dev", Owner: "alice", Tenant: "alice", Status: status, CreatedAt: now, LastActivity: now}); err != nil {
		t.Fatal(err)
	}
}

// quotaRecorded is all that a message or a run leaves behind in a sandbox.
func quotaRecorded(t *testing.T, st store.Store, id string) string {
	t.Helper()
	runs, err := st.ListRuns(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	for _, r := range runs {
		list, err := st.RunMessages(t.Context(), r.ID)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&out, "run %s %s %q messages %d\n", r.ID, r.Status, r.Task, len(list))
	}
	evs, err := st.QueryEvents(t.Context(), store.Filter{SandboxID: id, Types: []string{model.EventInput, model.EventRunQueued}, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range evs {
		fmt.Fprintf(&out, "event %d %s %q\n", e.ID, e.Type, e.Data)
	}
	return out.String()
}

func quotaPost(t *testing.T, s *stack, id, route, key string) (int, string, string, http.Header) {
	t.Helper()
	field := map[string]string{"messages": "text", "runs": "task"}[route]
	resp, body := call(t, "POST", s.platform.URL+"/v1/sandboxes/"+id+"/"+route, "alice-tok", map[string]any{field: deliveredText}, map[string]string{"Idempotency-Key": key})
	var got struct {
		Code string     `json:"code"`
		ID   string     `json:"id"`
		Run  *model.Run `json:"run"`
	}
	_ = json.Unmarshal([]byte(body), &got)
	if got.Run != nil {
		got.ID = got.Run.ID
	}
	return resp.StatusCode, got.Code, got.ID, resp.Header
}

func TestQuotaRefusalRecordsNothing(t *testing.T) {
	for _, c := range []struct{ name, route, mode string }{
		{"message, new run", "messages", deliverNew},
		{"message, task of a queued run", "messages", deliverAppend},
		{"message, input of a queued run", "messages", deliverInput},
		{"run", "runs", deliverNew},
	} {
		t.Run(c.name, func(t *testing.T) {
			eachQuotaStore(t, func(t *testing.T, st store.Store) {
				s := quotaStack(t, st, c.mode, 1)
				quotaSandbox(t, st, "sb_sleeps", model.StatusSleeping)
				quotaSandbox(t, st, "sb_awake", model.StatusRunning)
				if c.mode != deliverNew {
					if err := st.CreateRun(t.Context(), &model.Run{ID: "run_waits", SandboxID: "sb_sleeps", Tenant: "alice", Slug: "backend-dev", Task: "first", Status: model.RunQueued, CreatedAt: time.Now()}); err != nil {
						t.Fatal(err)
					}
				}
				before := quotaRecorded(t, st, "sb_sleeps")
				for range 2 { // the second is not told of a recorded one either
					if code, name, _, _ := quotaPost(t, s, "sb_sleeps", c.route, "k"); code != 429 || name != CodeQuota {
						t.Fatalf("over the quota: %d %s", code, name)
					}
					if after := quotaRecorded(t, st, "sb_sleeps"); after != before {
						t.Fatalf("refused, and recorded:\n%swas:\n%s", after, before)
					}
				}
				s.orch.Cfg.Quotas["alice"] = orchestrator.Quota{MaxAwake: 2}
				code, name, run, _ := quotaPost(t, s, "sb_sleeps", c.route, "k")
				if code != 202 || run == "" {
					t.Fatalf("repeat with a free slot: %d %s", code, name)
				}
				code, _, again, h := quotaPost(t, s, "sb_sleeps", c.route, "k")
				if code != 202 || again != run || h.Get("Idempotency-Replayed") != "true" {
					t.Fatalf("repeat of the success: %d %s, first %s", code, again, run)
				}
				if n := deliveredTimes(t, st, "sb_sleeps"); n != 1 {
					t.Fatalf("delivered %d times", n)
				}
				if sb, err := st.GetSandbox(t.Context(), "sb_sleeps"); err != nil || sb.Status != model.StatusWaking && sb.Status != model.StatusRunning {
					t.Fatalf("not woken: %+v %v", sb, err)
				}
			})
		})
	}
}

// An earlier attempt recorded the message and its answer was lost; the sandbox went to sleep and its
// slot to another. The repeat must not be told that the message was refused.
func TestQuotaDoesNotRefuseWhatIsRecorded(t *testing.T) {
	for _, route := range []string{"messages", "runs"} {
		t.Run(route, func(t *testing.T) {
			eachQuotaStore(t, func(t *testing.T, st store.Store) {
				s := quotaStack(t, st, deliverNew, 1)
				quotaSandbox(t, st, "sb_sleeps", model.StatusSleeping)
				quotaSandbox(t, st, "sb_awake", model.StatusRunning)
				body := `{"text":"` + deliveredText + `"}`
				if route == "runs" {
					body = `{"task":"` + deliveredText + `"}`
				}
				sum := sha256.Sum256([]byte(body + "\n"))
				full := "alice|POST /v1/sandboxes/sb_sleeps/" + route + "|k"
				res, _, err := st.ReserveIdempotent(t.Context(), full, hex.EncodeToString(sum[:]))
				if err != nil {
					t.Fatal(err)
				}
				id := orchestrator.KeyedID(res.Seed, "run")
				run := &model.Run{ID: id, SandboxID: "sb_sleeps", Tenant: "alice", Slug: "backend-dev", Task: deliveredText, Status: model.RunQueued, CreatedAt: time.Now()}
				ev := &model.Event{SandboxID: "sb_sleeps", RunID: id, Tenant: "alice", Slug: "backend-dev", Type: model.EventRunQueued}
				if err := st.CreateKeyedRun(t.Context(), run, ev, &store.KeyedSaid{Seed: res.Seed, Note: `{"run":"` + id + `","how":"new"}`}); err != nil {
					t.Fatal(err)
				}
				if err := st.ReleaseIdempotent(t.Context(), full, res.Token); err != nil {
					t.Fatal(err)
				}
				if code, name, got, _ := quotaPost(t, s, "sb_sleeps", route, "k"); code != 202 || got != id {
					t.Fatalf("repeat of a recorded one: %d %s %s, want 202 with %s", code, name, got, id)
				}
				if n := deliveredTimes(t, st, "sb_sleeps"); n != 1 {
					t.Fatalf("delivered %d times", n)
				}
			})
		})
	}
}

// Two replicas on one database: messages to two sleeping sandboxes compete for one slot, each sent to
// both replicas. Every answer is true: 202 has its message recorded once, 429 has none, and the
// refused one is sent by its repeat when the slot is free.
func TestQuotaRefusalIsTrueWithTwoReplicas(t *testing.T) {
	dsn := reviewPostgresURL(t)
	st := openReviewPostgres(t, dsn)
	replicas := []*stack{quotaStack(t, st, deliverNew, 1), quotaStack(t, openReviewPostgres(t, dsn), deliverNew, 1)}
	for round := range 8 {
		ids := []string{fmt.Sprintf("sb_a%d", round), fmt.Sprintf("sb_b%d", round)}
		for _, id := range ids {
			quotaSandbox(t, st, id, model.StatusSleeping)
		}
		var wg sync.WaitGroup
		codes := make([]int, 4) // the two keys of one sandbox, then those of the other
		for i := range codes {
			wg.Go(func() {
				codes[i], _, _, _ = quotaPost(t, replicas[i%2], ids[i/2], "messages", fmt.Sprintf("k%d", i))
			})
		}
		wg.Wait()
		var refused, awake string
		for i, id := range ids {
			want := 0
			for _, code := range codes[2*i : 2*i+2] {
				switch code {
				case 202:
					want++
				case 429:
				default:
					t.Fatalf("round %d: %v", round, codes)
				}
			}
			if n := deliveredTimes(t, st, id); n != want {
				t.Fatalf("round %d: %s has the message %d times, answers %v", round, id, n, codes)
			}
			if want == 0 {
				refused = id
			} else {
				awake = id
			}
		}
		if refused == "" || awake == "" {
			t.Fatalf("round %d: one slot, answers %v", round, codes)
		}
		if err := st.DeleteSandbox(t.Context(), awake); err != nil {
			t.Fatal(err)
		}
		i := 0
		if refused == ids[1] {
			i = 2
		}
		if code, name, _, _ := quotaPost(t, replicas[1], refused, "messages", fmt.Sprintf("k%d", i)); code != 202 {
			t.Fatalf("round %d: repeat with a free slot: %d %s", round, code, name)
		}
		if n := deliveredTimes(t, st, refused); n != 1 {
			t.Fatalf("round %d: the repeat delivered it %d times", round, n)
		}
		if err := st.DeleteSandbox(t.Context(), refused); err != nil {
			t.Fatal(err)
		}
	}
}
