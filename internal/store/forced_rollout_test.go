package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/events"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

var rolloutCfg = orchestrator.Config{Versions: map[string]string{"next": "img:2"}, StopTimeout: 300 * time.Millisecond, ReadyTimeout: 1500 * time.Millisecond}

// dying is a replica over the same cluster that stops for ever in the call to it that set names.
func (w *waiting) dying(set func(f *flakyRuntime, stuck chan struct{})) *orchestrator.Orchestrator {
	stuck := make(chan struct{})
	w.t.Cleanup(func() { close(stuck) })
	rt := &flakyRuntime{FakeRuntime: w.rt.FakeRuntime}
	set(rt, stuck)
	cfg := w.o.Cfg
	return orchestrator.New(w.st, rt, nil, events.New(), cfg, nil)
}

func (w *waiting) force(o *orchestrator.Orchestrator, resume bool) orchestrator.RolloutItem {
	w.t.Helper()
	res, err := o.Rollout(context.Background(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id, Force: true, Resume: &resume})
	if err != nil || len(res.Items) != 1 {
		w.t.Fatalf("rollout %+v, %v", res, err)
	}
	return res.Items[0]
}

// working is the run in progress.
func (w *waiting) working(text string) *model.Run {
	w.t.Helper()
	r := w.say(text)
	if got := w.claim(w.o); got == nil || got.ID != r.ID {
		w.t.Fatalf("claimed %+v", got)
	}
	return r
}

func (w *waiting) queued() []*model.Run {
	w.t.Helper()
	runs, err := w.st.QueryRuns(w.t.Context(), store.Filter{SandboxID: w.id, Status: string(model.RunQueued)})
	if err != nil {
		w.t.Fatal(err)
	}
	return runs
}

// interrupted leaves the sandbox as a replica that dies while it deletes the pod does.
func (w *waiting) interrupted(resume bool) {
	w.t.Helper()
	o := w.dying(func(f *flakyRuntime, stuck chan struct{}) { f.stuckDelete = stuck })
	go func() {
		_, _ = o.Rollout(context.Background(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id, Force: true, Resume: &resume})
	}()
	w.until("the interruption", func() bool { return w.status(w.id) == model.StatusStopping })
}

// The replica that rolls out dies at each call to the cluster. The continuation is there from the
// moment the run is cancelled, another replica finishes the restart, and the run is executed once.
func TestForcedRolloutOutlivesItsReplica(t *testing.T) {
	for name, at := range map[string]func(f *flakyRuntime, stuck chan struct{}){
		"deleting the pod": func(f *flakyRuntime, stuck chan struct{}) { f.stuckDelete = stuck },
		"creating the pod": func(f *flakyRuntime, stuck chan struct{}) { f.stuckCreate = stuck },
	} {
		t.Run(name, func(t *testing.T) {
			eachWaiting(t, rolloutCfg, func(w *waiting) {
				r := w.working("long work")
				o := w.dying(at)
				go func() {
					_, _ = o.Rollout(context.Background(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id, Force: true})
				}()
				w.until("the interruption", func() bool { return w.run(r.ID).Status == model.RunCancelled })
				q := w.queued()
				if len(q) != 1 || q[0].Mode != model.RunResume || q[0].ResumeOf != r.ID || q[0].Task != "long work" {
					w.t.Fatalf("queued %s", describe(q))
				}
				if got := w.claim(w.b); got != nil {
					w.t.Fatalf("the old pod claimed %+v", got)
				}
				w.until("a running sandbox on the new version", func() bool {
					w.b.Reconcile(w.t.Context())
					sb, err := w.st.GetSandbox(w.t.Context(), w.id)
					return err == nil && sb.Status == model.StatusRunning && sb.AgentVersion == "img:2"
				})
				if got := w.claim(w.b); got == nil || got.ID != q[0].ID {
					w.t.Fatalf("claimed %+v", got)
				}
				if got := w.claim(w.b); got != nil {
					w.t.Fatalf("claimed again %+v", got)
				}
			})
		})
	}
}

// The old pod is not deleted: the cluster refuses, or does not answer in time. The continuation runs
// once when a new pod takes the old one's place, and fails with the reason when none can.
func TestForcedRolloutWhosePodStays(t *testing.T) {
	for name, stays := range map[string]func(f *flakyRuntime){
		"refused":   func(f *flakyRuntime) { f.SetFailDelete(errors.New("the cluster refused")) },
		"timed out": func(f *flakyRuntime) { f.slowDelete = true },
	} {
		for _, replaced := range []bool{true, false} {
			t.Run(name+map[bool]string{true: ", replaced", false: ", for good"}[replaced], func(t *testing.T) {
				eachWaiting(t, rolloutCfg, func(w *waiting) {
					r := w.working("long work")
					w.rt.set(stays)
					if !replaced {
						w.rt.set(func(f *flakyRuntime) { f.create = errors.New("previous pod is still there") })
					}
					started := w.rt.created.Load()
					item := w.force(w.o, true)
					if item.Mode != model.RolloutForced || item.RunID != r.ID || item.ResumeID == "" || !strings.Contains(item.Reason, "delete pod") {
						w.t.Fatalf("%+v", item)
					}
					if !replaced {
						w.failed(item.ResumeID, "previous pod is still there")
						if n := w.rt.created.Load() - started; n > 2 {
							w.t.Fatalf("%d pods were started", n)
						}
						if got := w.claim(w.b); got != nil {
							w.t.Fatalf("claimed %+v", got)
						}
						return
					}
					w.passes("the sandbox to start", func() bool { return w.status(w.id) == model.StatusRunning })
					if n := w.rt.created.Load() - started; n != 1 {
						w.t.Fatalf("%d pods were started", n)
					}
					if got := w.claim(w.b); got == nil || got.ID != item.ResumeID {
						w.t.Fatalf("claimed %+v", got)
					}
					if got := w.claim(w.o); got != nil {
						w.t.Fatalf("claimed again %+v", got)
					}
				})
			})
		}
	}
}

// A write that fails changes nothing: the run goes on and the version waits.
func TestForcedRolloutThatIsNotWritten(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		r := w.working("long work")
		w.o.Store = refusesSettle{w.st}
		item := w.force(w.o, true)
		if item.Mode != model.RolloutDeferred || !strings.Contains(item.Reason, "not begun") {
			w.t.Fatalf("%+v", item)
		}
		if s := w.run(r.ID).Status; s != model.RunRunning || w.status(w.id) != model.StatusRunning || len(w.queued()) != 0 {
			w.t.Fatalf("run %s, sandbox %s, queued %s", s, w.status(w.id), describe(w.queued()))
		}
	})
}

type refusesSettle struct{ store.Store }

func (refusesSettle) SettleRunWithEvents(context.Context, store.Settle) (*model.Run, error) {
	return nil, errors.New("the database is away")
}

// A message said while the pod is replaced comes after the continuation, in either input mode; the
// runner is told to go on by the first and reads the message.
func TestMessageBehindTheContinuation(t *testing.T) {
	for _, input := range []string{"text", "stream-json"} {
		t.Run(input, func(t *testing.T) {
			eachWaiting(t, rolloutCfg, func(w *waiting) {
				w.o.Cfg.DefaultHarnessInput, w.b.Cfg.DefaultHarnessInput = input, input
				r := w.working("long work")
				w.interrupted(true)
				said := w.say("and mind the tests")
				w.passes("the sandbox to start", func() bool { return w.status(w.id) == model.StatusRunning })
				next := w.claim(w.b)
				if next == nil || next.Mode != model.RunResume || next.ResumeOf != r.ID || next.Task != "long work" {
					w.t.Fatalf("claimed %+v", next)
				}
				if input == "stream-json" {
					evs, err := w.st.QueryEvents(w.t.Context(), store.Filter{SandboxID: w.id, RunID: next.ID, Types: []string{model.EventInput}})
					if err != nil || said.ID != next.ID || len(evs) != 1 || evs[0].Data != "and mind the tests" {
						w.t.Fatalf("said to %s, input %+v, %v", said.ID, evs, err)
					}
					return
				}
				if err := w.b.FinishRun(w.t.Context(), w.id, next.ID, 0, nil); err != nil {
					w.t.Fatal(err)
				}
				got := w.claim(w.b)
				if got == nil || got.ID != said.ID || got.Mode != model.RunMessage || got.Task != "and mind the tests" || got.ResumeOf != next.ID {
					w.t.Fatalf("claimed %+v", got)
				}
			})
		})
	}
}

// The runner tells a text harness to go on, not the task of the run that resumes: a message said
// before that run is claimed is a run of its own.
func TestTextMessageToAWaitingContinuation(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		w.o.Cfg.DefaultHarnessInput = "text"
		w.working("long work")
		resumed := w.force(w.o, true).ResumeID
		one, two := w.say("one"), w.say("two")
		if got := w.run(resumed); got.Task != "long work" || one.ID == resumed || one.ResumeOf != resumed {
			w.t.Fatalf("the continuation is %q, said to %+v", got.Task, one)
		}
		if got := w.run(one.ID); two.ID != one.ID || got.Task != "one\n\ntwo" || got.Mode != model.RunMessage {
			w.t.Fatalf("the next run is %+v", got)
		}
	})
}

// The run a message comes after may have been dated by a replica whose clock is ahead.
func TestMessageAfterARunFromAnotherClock(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		w.o.Cfg.DefaultHarnessInput = "text"
		ahead := &model.Run{ID: "run_ahead", SandboxID: w.id, Tenant: "acme", Slug: "dev", Task: "long work", Status: model.RunQueued,
			Mode: model.RunResume, ResumeOf: "run_before", CreatedAt: time.Now().Add(time.Minute)}
		if err := w.st.CreateRun(w.t.Context(), ahead); err != nil {
			w.t.Fatal(err)
		}
		w.say("one")
		if got := w.claim(w.o); got == nil || got.ID != ahead.ID {
			w.t.Fatalf("claimed %+v", got)
		}
	})
}

// A person who stops the run they see stops what goes on in its place.
func TestStopDuringAForcedRollout(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		r := w.working("long work")
		w.rt.DeleteDelay = 400 * time.Millisecond
		over := make(chan struct{})
		go func() {
			defer close(over)
			_, _ = w.b.Rollout(context.Background(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id, Force: true})
		}()
		w.until("the interruption", func() bool { return w.run(r.ID).Status == model.RunCancelled })
		if _, err := w.o.CancelRun(w.t.Context(), w.id, r.ID); err != nil {
			w.t.Fatal(err)
		}
		<-over
		if q := w.queued(); len(q) != 0 {
			w.t.Fatalf("queued %s", describe(q))
		}
		if got := w.claim(w.b); got != nil {
			w.t.Fatalf("claimed %+v", got)
		}
	})
}

func TestForcedRolloutWithoutResume(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		r := w.working("long work")
		if item := w.force(w.o, false); item.Mode != model.RolloutForced || item.RunID != r.ID || item.ResumeID != "" || item.Reason != "" {
			w.t.Fatalf("%+v", item)
		}
		if s := w.run(r.ID).Status; s != model.RunCancelled || len(w.queued()) != 0 {
			w.t.Fatalf("run %s, queued %s", s, describe(w.queued()))
		}
	})
}

// A version that waits is no reason to start a sandbox a person put to sleep.
func TestSleepWithAPendingVersion(t *testing.T) {
	eachWaiting(t, rolloutCfg, func(w *waiting) {
		w.working("long work")
		if res, err := w.o.Rollout(w.t.Context(), orchestrator.RolloutRequest{Version: "next", Sandbox: w.id}); err != nil || res.Items[0].Mode != model.RolloutDeferred {
			w.t.Fatalf("%+v, %v", res, err)
		}
		w.say("later")
		if _, err := w.o.Sleep(w.t.Context(), w.id, true); err != nil {
			w.t.Fatal(err)
		}
		if len(w.queued()) != 1 {
			w.t.Fatalf("queued %s", describe(w.queued()))
		}
		for range 3 {
			w.o.Reconcile(w.t.Context())
			time.Sleep(20 * time.Millisecond)
		}
		if s := w.status(w.id); s != model.StatusSleeping {
			w.t.Fatalf("the sandbox is %s", s)
		}
	})
}
