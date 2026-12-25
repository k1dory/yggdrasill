package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

const (
	goneID  = "0b7e5a52-9f3c-4c1e-8f0a-5d1f2a3b4c5d"
	keptID  = "1c8f6b63-0a4d-4d2f-9a1b-6e2a3b4c5d6e"
	goneSes = "ses_d56497977fferHE1bYnPE3UVZJ"
)

// eraseWorld is a home and a workspace with files, stubs of the agents' commands that log their
// arguments and fail while "fail" is there, and a control plane that lists erasures.
type eraseWorld struct {
	home, ws, bin string
	c             *client

	mu     sync.Mutex
	list   []model.AgentErasure
	polls  [][]string // X-Runner-Can of each poll for a run
	order  []string
	status int
	onPoll func()
}

func newEraseWorld(t *testing.T, list ...model.AgentErasure) *eraseWorld {
	t.Helper()
	dir := t.TempDir()
	w := &eraseWorld{home: filepath.Join(dir, "home"), ws: filepath.Join(dir, "ws"), bin: filepath.Join(dir, "bin"), list: list}
	for i := range w.list {
		w.list[i].ID = int64(i + 1)
	}
	for _, d := range []string{w.home, w.ws, w.bin} {
		mustOK(t, os.MkdirAll(d, 0o755))
	}
	t.Setenv("HOME", w.home)
	t.Setenv("SANDBOX_WORKSPACE", w.ws)
	t.Setenv("PATH", w.bin+":/usr/bin:/bin")
	for _, v := range []string{"CLAUDE_CONFIG_DIR", "CODEX_HOME", "HERMES_HOME", "XDG_DATA_HOME"} {
		t.Setenv(v, "")
	}
	for _, name := range []string{"codex", "opencode", "hermes"} {
		mustOK(t, os.WriteFile(filepath.Join(w.bin, name), []byte("#!/bin/sh\necho \""+name+" $* in $PWD\" >> '"+dir+"/log'\n[ ! -e '"+dir+"/fail' ] || { cat '"+dir+"/fail'; exit 1; }\n"), 0o755))
	}
	srv := httptest.NewServer(http.HandlerFunc(w.serve))
	t.Cleanup(srv.Close)
	w.c = &client{base: srv.URL, http: srv.Client()}
	return w
}

func mustOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (w *eraseWorld) serve(rw http.ResponseWriter, r *http.Request) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch id, ack := strings.CutPrefix(r.URL.Path, "/agent/erasures/"); {
	case ack:
		w.order = append(w.order, "erased "+id)
		n, _ := strconv.ParseInt(id, 10, 64)
		w.list = slices.DeleteFunc(w.list, func(a model.AgentErasure) bool { return a.ID == n })
		rw.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/agent/erasures":
		if w.status != 0 {
			http.Error(rw, "no", w.status)
			return
		}
		_ = json.NewEncoder(rw).Encode(map[string]any{"erasures": w.list})
	case r.URL.Path == "/agent/runs/next":
		w.order = append(w.order, "poll")
		w.polls = append(w.polls, r.Header.Values("X-Runner-Can"))
		if w.onPoll != nil {
			w.onPoll()
		}
		rw.WriteHeader(http.StatusNoContent)
	}
}

func (w *eraseWorld) put(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, n := range names {
		mustOK(t, os.MkdirAll(filepath.Join(root, filepath.Dir(n)), 0o755))
		mustOK(t, os.WriteFile(filepath.Join(root, n), []byte("x"), 0o644))
	}
}

func tree(t *testing.T, root string) (out []string) {
	t.Helper()
	mustOK(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(root, p)
			out = append(out, rel)
		}
		return err
	}))
	slices.Sort(out)
	return out
}

func (w *eraseWorld) commands(t *testing.T) string {
	t.Helper()
	b, _ := os.ReadFile(filepath.Join(filepath.Dir(w.bin), "log"))
	return string(b)
}

func (w *eraseWorld) erase(t *testing.T) (done bool, left int) {
	t.Helper()
	done = (&eraser{c: w.c, retry: map[int64]eraseRetry{}}).erase(t.Context())
	w.mu.Lock()
	defer w.mu.Unlock()
	return done, len(w.list)
}

func session(id string) model.AgentErasure {
	return model.AgentErasure{Kind: model.EraseSession, Name: id}
}
func file(name string) model.AgentErasure {
	return model.AgentErasure{Kind: model.EraseFile, Name: name}
}

func TestEraseTakesTheSessionsFilesAndNoOthers(t *testing.T) {
	w := newEraseWorld(t, session(goneID), session(goneSes), file("uploads/a.txt"), file("uploads/missing.txt"))
	const p = ".claude/projects/-workspace/"
	gone := []string{p + goneID + ".jsonl", p + goneID + "/subagents/agent-1.jsonl", p + goneID + "/tool-results/b.txt",
		".claude/projects/-workspace-repo/" + goneID + ".jsonl", ".claude/file-history/" + goneID + "/v1", ".claude/session-env/" + goneID + "/e",
		".codex/sessions/2026/12/24/rollout-2026-12-24T10-00-00-" + goneID + ".jsonl", ".codex/archived_sessions/rollout-2026-12-24T09-00-00-" + goneID + ".jsonl",
		".sandbox-acp-usage/" + goneID + ".json", ".sandbox-acp-usage/" + goneSes + ".json"}
	kept := []string{p + keptID + ".jsonl", p + keptID + "/subagents/agent-1.jsonl", p + "memory/MEMORY.md", p + goneID + ".jsonl.mine", ".claude/CLAUDE.md",
		".codex/sessions/2026/12/24/rollout-2026-12-24T10-00-00-" + keptID + ".jsonl", ".codex/memories/m.md", ".codex/state_5.sqlite",
		".local/share/opencode/opencode.db", ".sandbox-acp-usage/" + keptID + ".json", "notes/" + goneID + ".jsonl"}
	w.put(t, w.home, append(slices.Clone(gone), kept...)...)
	w.put(t, w.ws, "uploads/a.txt", "uploads/b.txt", "a.txt")
	if done, left := w.erase(t); !done || left != 0 {
		t.Fatalf("done %v, %d left", done, left)
	}
	slices.Sort(kept)
	if got := tree(t, w.home); !slices.Equal(got, kept) {
		t.Fatalf("home has\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(kept, "\n"))
	}
	if got := tree(t, w.ws); !slices.Equal(got, []string{"a.txt", "uploads/b.txt"}) {
		t.Fatalf("workspace has %q", got)
	}
	home, _ := filepath.EvalSymlinks(w.home)
	want := "codex delete --force " + goneID + " in " + home + "\nopencode session delete --standalone " + goneSes + " in " + home + "\n"
	if got := strings.ReplaceAll(w.commands(t), " in "+w.home, " in "+home); got != want {
		t.Fatalf("ran\n%s\nwant\n%s", got, want)
	}
}

func TestEraseHermesSession(t *testing.T) {
	id := "local-" + strings.Repeat("0f", 32)
	w := newEraseWorld(t, session(id))
	t.Setenv("HERMES_HOME", filepath.Join(w.home, ".hermes"))
	w.put(t, w.home, ".hermes/state.db", ".hermes/memories/USER.md")
	if done, left := w.erase(t); !done || left != 0 {
		t.Fatalf("done %v, %d left", done, left)
	}
	if got := w.commands(t); !strings.HasPrefix(got, "hermes sessions delete --yes "+id+" in ") {
		t.Fatalf("ran %q", got)
	}
	// Erased, but the acknowledgement was lost.
	mustOK(t, os.WriteFile(filepath.Join(filepath.Dir(w.bin), "fail"), []byte("No session '"+id+"'. Run: hermes sessions list to find the id."), 0o644))
	w.list = []model.AgentErasure{{ID: 9, Kind: model.EraseSession, Name: id}}
	if done, left := w.erase(t); !done || left != 0 {
		t.Fatalf("again: done %v, %d left", done, left)
	}
}

// What an id or a path may not be: nothing is removed and nothing is run.
func TestEraseTakesNoOtherPaths(t *testing.T) {
	w := newEraseWorld(t, session("*"), session("../../ws"), session("--all"), session(goneID+"/../"+keptID), session("ses_x;rm"), session(""), session("."))
	w.put(t, w.home, ".claude/projects/p/"+keptID+".jsonl", ".codex/x", ".local/share/opencode/opencode.db", ".hermes/state.db", ".sandbox-acp-usage/a.json")
	w.put(t, w.ws, "uploads/b.txt", "secret.txt")
	before := append(tree(t, w.home), tree(t, w.ws)...)
	if done, left := w.erase(t); !done || left != 0 {
		t.Fatalf("done %v, %d left: ids of no agent are not asked again", done, left)
	}
	for _, name := range []string{"secret.txt", "uploads", "uploads/", "uploads/../secret.txt", "/etc/passwd", "uploads/*", ""} {
		err := eraseUpload(w.ws, name)
		if err == nil && name != "uploads/*" {
			t.Errorf("%q was taken for an upload", name)
		}
	}
	if after := append(tree(t, w.home), tree(t, w.ws)...); !slices.Equal(after, before) {
		t.Fatalf("was %q, is %q", before, after)
	}
	if got := w.commands(t); got != "" {
		t.Fatalf("ran %q", got)
	}
}

func TestEraseFollowsNoLinks(t *testing.T) {
	w := newEraseWorld(t, file("uploads/dir/a.txt"), file("uploads/link.txt"), session(goneID))
	w.put(t, w.ws, "repo/a.txt", "repo/b.txt", "uploads/x")
	mustOK(t, os.Symlink("../repo", filepath.Join(w.ws, "uploads/dir")))
	mustOK(t, os.Symlink("../repo/b.txt", filepath.Join(w.ws, "uploads/link.txt")))
	w.put(t, w.home, "elsewhere/p/"+goneID+".jsonl", ".claude/x")
	mustOK(t, os.Symlink("../elsewhere", filepath.Join(w.home, ".claude/projects")))
	if done, left := w.erase(t); done || left != 2 {
		t.Fatalf("done %v, %d left: what is behind a link is not erased, and not said to be", done, left)
	}
	if got := tree(t, w.ws); !slices.Equal(got, []string{"repo/a.txt", "repo/b.txt", "uploads/dir", "uploads/x"}) {
		t.Fatalf("workspace has %q", got)
	}
	if got := tree(t, w.home); !slices.Contains(got, "elsewhere/p/"+goneID+".jsonl") {
		t.Fatalf("home has %q", got)
	}
}

// A command that fails is tried again, later; one that says the session is not there is not.
func TestEraseTriesAFailedCommandAgain(t *testing.T) {
	w := newEraseWorld(t, session(goneID), session(goneSes))
	rollout := ".codex/sessions/2026/12/24/rollout-2026-12-24T10-00-00-" + goneID + ".jsonl"
	w.put(t, w.home, rollout, ".local/share/opencode/opencode.db")
	fail := filepath.Join(filepath.Dir(w.bin), "fail")
	mustOK(t, os.WriteFile(fail, []byte("Session not found: "+goneSes), 0o644))
	e := &eraser{c: w.c, retry: map[int64]eraseRetry{}}
	if e.erase(t.Context()) || len(w.list) != 1 || w.list[0].Name != goneID {
		t.Fatalf("left %+v", w.list)
	}
	if got := tree(t, w.home); !slices.Contains(got, rollout) {
		t.Fatal("the rollout went without the rows of the database")
	}
	ran := w.commands(t)
	if e.erase(t.Context()) || w.commands(t) != ran {
		t.Fatal("tried again at once")
	}
	mustOK(t, os.Remove(fail))
	e.retry[1] = eraseRetry{at: time.Now(), wait: time.Minute}
	if !e.erase(t.Context()) || len(w.list) != 0 || len(e.retry) != 0 {
		t.Fatalf("left %+v, retry %v", w.list, e.retry)
	}
}

// The runner erases before it takes a run, says so, and again after each poll. While something
// cannot be erased, or the control plane is of an older release, it takes runs all the same.
func TestRunnerErasesBeforeItTakesARun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		broken bool
		want   string
		can    []string
	}{
		{"erased", 0, false, "[erased 1 poll erased 2 poll]", []string{"switch-model", "turn-settings", "recall-input", "erase-files"}},
		{"cannot", 0, true, "[poll poll]", []string{"switch-model", "turn-settings", "recall-input"}},
		{"older control plane", 404, false, "[poll poll]", []string{"switch-model", "turn-settings", "recall-input", "erase-files"}},
		{"failing control plane", 503, false, "[poll poll]", []string{"switch-model", "turn-settings", "recall-input"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newEraseWorld(t, session(goneSes))
			w.put(t, w.home, ".local/share/opencode/opencode.db")
			w.status = tc.status
			if tc.broken {
				mustOK(t, os.WriteFile(filepath.Join(filepath.Dir(w.bin), "fail"), []byte("database is locked"), 0o644))
			}
			ctx, cancel := context.WithCancel(t.Context())
			w.onPoll = func() {
				if len(w.polls) == 2 {
					cancel()
				} else if !tc.broken && tc.status == 0 {
					w.list = append(w.list, model.AgentErasure{ID: 2, Kind: model.EraseFile, Name: "uploads/none"})
				}
			}
			serveRuns(ctx, w.c)
			w.mu.Lock()
			defer w.mu.Unlock()
			if got := fmt.Sprint(w.order); got != tc.want {
				t.Fatalf("order %s, want %s", got, tc.want)
			}
			if !slices.Equal(w.polls[0], tc.can) {
				t.Fatalf("the poll said %q, want %q", w.polls[0], tc.can)
			}
		})
	}
}
