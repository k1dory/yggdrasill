package store_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// flakyRuntime is a cluster whose pods can be made to fail.
type flakyRuntime struct {
	*orchestrator.FakeRuntime
	mu      sync.Mutex
	create  error // of CreatePod
	status  error // of PodStatus, for every pod
	pending bool  // pods never become ready
	created atomic.Int32

	slowDelete               bool          // DeletePod takes longer than its caller waits
	stuckDelete, stuckCreate chan struct{} // until closed the call does not return: its caller is gone
}

func (f *flakyRuntime) set(change func(f *flakyRuntime)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *flakyRuntime) CreatePod(ctx context.Context, sb *model.Sandbox) (string, error) {
	f.created.Add(1)
	f.mu.Lock()
	err, stuck := f.create, f.stuckCreate
	f.mu.Unlock()
	if stuck != nil {
		<-stuck
		return "", errors.New("gone")
	}
	if err != nil {
		return "", err
	}
	return f.FakeRuntime.CreatePod(ctx, sb)
}

func (f *flakyRuntime) DeletePod(ctx context.Context, sb *model.Sandbox) error {
	f.mu.Lock()
	stuck, slow := f.stuckDelete, f.slowDelete
	f.mu.Unlock()
	if slow {
		<-ctx.Done()
		return ctx.Err()
	}
	if stuck != nil {
		<-stuck
		return errors.New("gone")
	}
	return f.FakeRuntime.DeletePod(ctx, sb)
}

func (f *flakyRuntime) PodStatus(ctx context.Context, sb *model.Sandbox) (bool, string, error) {
	f.mu.Lock()
	status, pending := f.status, f.pending
	f.mu.Unlock()
	if status != nil {
		return false, "", status
	}
	ready, ip, err := f.FakeRuntime.PodStatus(ctx, sb)
	return ready && !pending, ip, err
}

// waiting is a sandbox, its cluster and two replicas over one store.
type waiting struct {
	t    *testing.T
	st   store.Store
	rt   *flakyRuntime
	o, b *orchestrator.Orchestrator
	id   string
}

func eachWaiting(t *testing.T, cfg orchestrator.Config, body func(w *waiting)) {
	cfg.DefaultHarnessInput = "stream-json"
	run := func(t *testing.T, st store.Store) {
		w := &waiting{t: t, st: st, rt: &flakyRuntime{FakeRuntime: orchestrator.NewFakeRuntime()}}
		w.o = orchestrator.New(st, w.rt, nil, events.New(), cfg, nil)
		w.b = orchestrator.New(st, w.rt, nil, events.New(), cfg, nil)
		w.id = w.create("chat")
		body(w)
	}
	t.Run("memory", func(t *testing.T) { run(t, store.NewMemory()) })
	t.Run("postgres", func(t *testing.T) { run(t, lifecycleRound2Postgres(t)) })
}

func (w *waiting) create(name string) string {
	w.t.Helper()
	sb, err := w.o.Create(w.t.Context(), orchestrator.CreateRequest{Name: name, Slug: "dev", Tenant: "acme", Owner: "alice"})
	if err != nil {
		w.t.Fatal(err)
	}
	w.until("the sandbox to start", func() bool { return w.status(sb.ID) == model.StatusRunning })
	return sb.ID
}

func (w *waiting) until(what string, cond func() bool) {
	w.t.Helper()
	for deadline := time.Now().Add(8 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			sb, _ := w.st.GetSandbox(w.t.Context(), w.id)
			runs, _ := w.st.ListRuns(w.t.Context(), w.id)
			w.t.Fatalf("timed out waiting for %s; sandbox %s (%s), runs %s", what, sb.Status, sb.Error, describe(runs))
		}
	}
}

func describe(runs []*model.Run) (out string) {
	for _, r := range runs {
		out += fmt.Sprintf("[%s %q %s]", r.ID, r.Task, r.Status)
	}
	return out
}

func (w *waiting) status(id string) model.SandboxStatus {
	w.t.Helper()
	sb, err := w.st.GetSandbox(w.t.Context(), id)
	if err != nil {
		w.t.Fatal(err)
	}
	return sb.Status
}

func (w *waiting) say(text string) *model.Run {
	w.t.Helper()
	r, _, err := w.o.Say(w.t.Context(), w.id, text)
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

func (w *waiting) run(id string) *model.Run {
	w.t.Helper()
	r, err := w.st.GetRun(w.t.Context(), id)
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

// claim is the pod taking its next run; nil when there is none.
func (w *waiting) claim(o *orchestrator.Orchestrator) *model.Run {
	w.t.Helper()
	r, err := o.NextRun(w.t.Context(), w.id, 0)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		w.t.Fatal(err)
	}
	return r
}

// passes runs the reconciler until cond holds.
func (w *waiting) passes(what string, cond func() bool) {
	w.t.Helper()
	w.until(what, func() bool { w.o.Reconcile(w.t.Context()); return cond() })
}

// failed waits for the run to fail, and wants its reason in the stream before run.finished.
func (w *waiting) failed(id, reason string) {
	w.t.Helper()
	w.passes("run "+id+" to fail", func() bool { return w.run(id).Status == model.RunFailed })
	evs, err := w.st.QueryEvents(w.t.Context(), store.Filter{SandboxID: w.id, RunID: id})
	if err != nil {
		w.t.Fatal(err)
	}
	said, named, finished := false, false, 0
	for _, e := range evs {
		switch {
		case e.Type == model.EventRunOutput && strings.HasPrefix(e.Data, "[control plane] run not started: ") && strings.Contains(e.Data, reason):
			said = finished == 0
		case e.Type == model.EventRunOutput && strings.Contains(e.Data, `"unprocessed"`):
			named = strings.Contains(e.Data, "failed before it started")
		case e.Type == model.EventRunDone:
			finished++
		}
	}
	if !said || !named || finished != 1 {
		w.t.Fatalf("reason %v, messages named %v, run.finished %d times: %+v", said, named, finished, evs)
	}
	if n, err := w.st.WaitingMessages(w.t.Context(), w.id, ""); err != nil || n != 0 {
		w.t.Fatalf("%d messages still wait (%v)", n, err)
	}
}

// The pod is gone in the middle of a turn, the turn failed, and the next message comes while the
// sandbox still reads running. It is executed, once, by the pod that follows.
func TestMessageAfterALostPodIsExecuted(t *testing.T) {
	eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
		first := w.say("first")
		if r := w.claim(w.o); r == nil || r.ID != first.ID {
			t.Fatalf("claimed %+v", r)
		}
		w.rt.LosePod(w.id)
		if err := w.o.FinishRun(w.t.Context(), w.id, first.ID, 1, nil); err != nil {
			w.t.Fatal(err)
		}
		next := w.say("second")
		if s := w.status(w.id); s != model.StatusRunning || next.ID == first.ID {
			w.t.Fatalf("sandbox %s, run %s", s, next.ID)
		}
		started := w.rt.created.Load()
		// Two leaders at once, as when the lease changes hands.
		w.o.Reconcile(w.t.Context())
		w.b.Reconcile(w.t.Context())
		w.until("the sandbox to start again", func() bool { return w.status(w.id) == model.StatusRunning })
		if n := w.rt.created.Load() - started; n != 1 {
			w.t.Fatalf("%d pods were started", n)
		}
		if r := w.claim(w.b); r == nil || r.ID != next.ID {
			w.t.Fatalf("claimed %+v", r)
		}
		if r := w.claim(w.o); r != nil {
			w.t.Fatalf("claimed again: %+v", r)
		}
	})
}

// However a start fails, a run that had its start ends with the reason, and the pod is not started
// in a circle.
func TestQueuedRunFailsWithItsSandbox(t *testing.T) {
	for name, c := range map[string]struct {
		breaks func(f *flakyRuntime)
		reason string
		starts int32
	}{
		"no room for the pod":      {func(f *flakyRuntime) { f.create = errors.New("exceeded quota") }, "exceeded quota", 2},
		"image never comes":        {func(f *flakyRuntime) { f.pending = true }, "did not become ready", 1},
		"evicted before it starts": {func(f *flakyRuntime) { f.status = fmt.Errorf("%w: Evicted", orchestrator.ErrPodTerminated) }, "Evicted", 1},
	} {
		t.Run(name, func(t *testing.T) {
			eachWaiting(t, orchestrator.Config{ReadyTimeout: 1500 * time.Millisecond}, func(w *waiting) {
				r := w.say("hello")
				w.rt.set(c.breaks)
				w.rt.LosePod(w.id)
				started := w.rt.created.Load()
				w.failed(r.ID, c.reason)
				for range 3 {
					w.o.Reconcile(w.t.Context())
					time.Sleep(20 * time.Millisecond)
				}
				if n := w.rt.created.Load() - started; n != c.starts {
					w.t.Fatalf("%d pods were started", n)
				}
				if s := w.status(w.id); s != model.StatusError {
					w.t.Fatalf("the sandbox is %s", s)
				}
				// The chat goes on once the cluster does.
				w.rt.set(func(f *flakyRuntime) { f.create, f.status, f.pending = nil, nil, false })
				again := w.say("again")
				w.until("the next message to start the sandbox", func() bool { return w.status(w.id) == model.StatusRunning })
				if got := w.claim(w.o); got == nil || got.ID != again.ID {
					w.t.Fatalf("claimed %+v", got)
				}
			})
		})
	}
}

// A pod that becomes ready and dies before it takes a run gets one start; one that dies on a run
// gets another for the run after it.
func TestPodThatKeepsDying(t *testing.T) {
	eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
		task := func(text string) *model.Run {
			r, err := w.o.CreateRun(w.t.Context(), w.id, text)
			if err != nil {
				w.t.Fatal(err)
			}
			return r
		}
		one, two := task("one"), task("two")
		started := w.rt.created.Load()
		lose := func(starts int32) {
			w.t.Helper()
			w.rt.LosePod(w.id)
			w.passes("the next start", func() bool { return w.rt.created.Load()-started == starts && w.status(w.id) == model.StatusRunning })
		}
		lose(1)
		if r := w.claim(w.o); r == nil || r.ID != one.ID {
			w.t.Fatalf("claimed %+v", r)
		}
		lose(2) // it died on the first run: the second has not been tried
		if r := w.run(one.ID); r.Status != model.RunFailed {
			w.t.Fatalf("the first run is %s", r.Status)
		}
		w.rt.LosePod(w.id) // nothing was taken: no further start
		w.failed(two.ID, "pod disappeared")
		if n := w.rt.created.Load() - started; n != 2 {
			w.t.Fatalf("%d pods were started", n)
		}
	})
}

// A run that continues after a rollout is treated as any other: its pod gets one more start.
func TestResumeRunOfAPodThatDoesNotStart(t *testing.T) {
	eachWaiting(t, orchestrator.Config{Versions: map[string]string{"next": "img:2"}}, func(w *waiting) {
		w.say("long work")
		if w.claim(w.o) == nil {
			w.t.Fatal("no run to claim")
		}
		w.rt.set(func(f *flakyRuntime) { f.create = errors.New("no such image") })
		if _, err := w.o.Rollout(w.t.Context(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id, Force: true}); err != nil {
			w.t.Fatal(err)
		}
		runs, err := w.st.QueryRuns(w.t.Context(), store.Filter{SandboxID: w.id, Status: string(model.RunQueued)})
		if err != nil || len(runs) != 1 || runs[0].Mode != model.RunResume {
			w.t.Fatalf("queued %s, %v", describe(runs), err)
		}
		w.failed(runs[0].ID, "no such image")
	})
}

// What a person decided stands: a cancelled run starts nothing, a sandbox put to sleep stays asleep
// with the message that waits in it, one being deleted is left to its deletion.
func TestQueuedRunsRespectThePerson(t *testing.T) {
	still := func(w *waiting, want model.SandboxStatus) {
		w.t.Helper()
		started := w.rt.created.Load()
		for range 3 {
			w.o.Reconcile(w.t.Context())
			time.Sleep(20 * time.Millisecond)
		}
		if n := w.rt.created.Load() - started; n != 0 || w.status(w.id) != want {
			w.t.Fatalf("%d pods started, the sandbox is %s", n, w.status(w.id))
		}
	}
	t.Run("cancelled", func(t *testing.T) {
		eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
			r := w.say("no, wait")
			w.rt.LosePod(w.id)
			if _, err := w.o.CancelRun(w.t.Context(), w.id, r.ID); err != nil {
				w.t.Fatal(err)
			}
			still(w, model.StatusError)
			if got := w.run(r.ID); got.Status != model.RunCancelled {
				w.t.Fatalf("the run is %s", got.Status)
			}
		})
	})
	t.Run("asleep", func(t *testing.T) {
		eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
			r := w.say("later")
			if _, err := w.o.Sleep(w.t.Context(), w.id, true); err != nil {
				w.t.Fatal(err)
			}
			still(w, model.StatusSleeping)
			if got := w.run(r.ID); got.Status != model.RunQueued {
				w.t.Fatalf("the run is %s", got.Status)
			}
		})
	})
	t.Run("deleting", func(t *testing.T) {
		eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
			w.say("too late")
			w.rt.SetFailDelete(errors.New("the cluster is away"))
			if err := w.o.Delete(w.t.Context(), w.id); err == nil {
				w.t.Fatal("deleted")
			}
			still(w, model.StatusDeleting)
		})
	})
}

// A message that comes while the pod is being taken down finds the sandbox neither running nor
// asleep: the pod that follows takes it.
func TestMessageWhileTheSandboxGoesToSleep(t *testing.T) {
	eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
		w.rt.DeleteDelay = 400 * time.Millisecond
		slept := make(chan error, 1)
		go func() { _, err := w.o.Sleep(context.Background(), w.id, false); slept <- err }()
		w.until("the stop to begin", func() bool { return w.status(w.id) == model.StatusStopping })
		r := w.say("one more thing")
		if err := <-slept; err != nil {
			w.t.Fatal(err)
		}
		w.passes("the sandbox to start", func() bool { return w.status(w.id) == model.StatusRunning })
		if got := w.claim(w.o); got == nil || got.ID != r.ID {
			w.t.Fatalf("claimed %+v", got)
		}
	})
}

// staleActivity lists the sandboxes as they were before the last message.
type staleActivity struct{ store.Store }

func (s staleActivity) ListSandboxes(ctx context.Context) ([]*model.Sandbox, error) {
	sbs, err := s.Store.ListSandboxes(ctx)
	for _, sb := range sbs {
		sb.LastActivity = sb.LastActivity.Add(-2 * time.Hour)
	}
	return sbs, err
}

// A message that comes while a pass of the reconciler is on its way to an idle sandbox is not put to
// sleep with it.
func TestMessageToASandboxFoundIdle(t *testing.T) {
	eachWaiting(t, orchestrator.Config{}, func(w *waiting) {
		r := w.say("just in time")
		w.o.Store = staleActivity{w.st}
		w.o.Reconcile(w.t.Context())
		if got := w.claim(w.b); got == nil || got.ID != r.ID {
			w.t.Fatalf("claimed %+v, the sandbox is %s", got, w.status(w.id))
		}
	})
}

// The quota of awake sandboxes is taken when the pod is lost: the start is tried again until there
// is room, and given up with the reason when there is none for as long as a start may take.
func TestQueuedRunAndTheAwakeQuota(t *testing.T) {
	for name, room := range map[string]bool{"room comes": true, "no room": false} {
		t.Run(name, func(t *testing.T) {
			cfg := orchestrator.Config{DefaultQuota: orchestrator.Quota{MaxAwake: 1}, ReadyTimeout: 1500 * time.Millisecond}
			if room {
				cfg.ReadyTimeout = time.Minute
			}
			eachWaiting(t, cfg, func(w *waiting) {
				if _, err := w.o.Sleep(w.t.Context(), w.id, true); err != nil {
					w.t.Fatal(err)
				}
				other := w.create("other")
				sb, err := w.st.GetSandbox(w.t.Context(), w.id)
				if err != nil {
					w.t.Fatal(err)
				}
				// As a lost pod leaves it, with another sandbox awake in its place.
				sb.Status, sb.Error = model.StatusError, "pod disappeared"
				if err := w.st.UpdateSandbox(w.t.Context(), sb); err != nil {
					w.t.Fatal(err)
				}
				if err := w.st.AppendEvent(w.t.Context(), &model.Event{SandboxID: w.id, Type: model.EventStatus, Data: "error", At: time.Now()}); err != nil {
					w.t.Fatal(err)
				}
				r := w.say("hello")
				if !room {
					w.failed(r.ID, "quota")
					return
				}
				w.o.Reconcile(w.t.Context())
				time.Sleep(50 * time.Millisecond)
				if got := w.run(r.ID); got.Status != model.RunQueued {
					w.t.Fatalf("the run is %s", got.Status)
				}
				if _, err := w.o.Sleep(w.t.Context(), other, true); err != nil {
					w.t.Fatal(err)
				}
				w.passes("the sandbox to start", func() bool { return w.status(w.id) == model.StatusRunning })
			})
		})
	}
}
