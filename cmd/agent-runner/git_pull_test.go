package main

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/gitsync/gittest"
	"agent-sandbox/internal/model"
)

var pullIt = model.GitRequest{Do: model.GitDoPull}

// settled: the checkout is at commit with nothing changed, as plain git sees it.
func (w *gitWorld) settled(commit string) {
	w.t.Helper()
	if head := w.git("rev-parse", "main"); head != commit {
		w.t.Fatalf("main is at %s, not at %s", head, commit)
	}
	if s := w.git("status", "--porcelain"); s != "" {
		w.t.Fatalf("status is not clean:\n%s", s)
	}
	for _, left := range []string{gitJournal, "index.lock"} {
		if _, err := os.Lstat(filepath.Join(w.top, ".git", left)); err == nil {
			w.t.Fatalf("%s is left", left)
		}
	}
	w.git("fsck", "--strict")
}

func TestPullGoesForward(t *testing.T) {
	w := newGitWorld(t)
	first := w.origin.Commit(t, map[string]string{"a": "1\n", "dir/b": "1\n", "gone/x": "1\n"}, "one")
	w.clone()
	gittest.Git(t, w.origin.Work, "rm", "-q", "-r", "gone")
	if err := os.Symlink("a", w.origin.Work+"/link"); err != nil {
		t.Fatal(err)
	}
	second := w.origin.Commit(t, map[string]string{"a": "2\n", "new/c": "1\n"}, "two")
	third := w.origin.Commit(t, map[string]string{"a": "3\n"}, "three")

	var p model.GitPull
	w.ok(".", model.GitRequest{Do: model.GitDoPull, Branch: "main", Rev: second}, &p)
	if p != (model.GitPull{From: first, To: second, Updated: true}) {
		t.Fatalf("pull = %+v", p)
	}
	w.settled(second)
	if got := w.tree(); !maps.Equal(got, map[string]string{".": "dir", "a": "2\n", "dir": "dir", "dir/b": "1\n", "link": "a", "new": "dir", "new/c": "1\n"}) {
		t.Fatalf("files = %v", got)
	}
	if r := w.git("rev-parse", "origin/main"); r != third {
		t.Fatalf("origin/main = %s", r)
	}
	if l := w.git("reflog", "-1", "--format=%gs", "main"); l != "pull: Fast-forward" {
		t.Fatalf("reflog = %q", l)
	}
	// The same request again, with edits begun since: it is done already, and they are left alone.
	w.write(map[string]string{"a": "mine\n"})
	p = model.GitPull{}
	w.ok(".", model.GitRequest{Do: model.GitDoPull, Branch: "main", Rev: second}, &p)
	if p != (model.GitPull{From: second, To: second}) || w.tree()["a"] != "mine\n" {
		t.Fatalf("again = %+v", p)
	}
	w.write(map[string]string{"a": "2\n"})
	w.ok("repo/dir", pullIt, &p)
	w.settled(third)
	w.ok(".", pullIt, &p)
	if p.Updated {
		t.Fatalf("nothing new = %+v", p)
	}
}

// Whatever refuses a pull leaves files, index and refs as they were.
func TestPullRefusesAndTouchesNothing(t *testing.T) {
	for name, c := range map[string]struct {
		code string
		q    model.GitRequest
		set  func(w *gitWorld) error
		say  string
	}{
		"a changed file":               {model.GitLocalChanges, pullIt, func(w *gitWorld) error { w.write(map[string]string{"other": "mine"}); return nil }, "repo/other"},
		"a staged file":                {model.GitLocalChanges, pullIt, func(w *gitWorld) error { w.write(map[string]string{"n": "mine"}); w.git("add", "n"); return nil }, "repo/n"},
		"an untracked file in the way": {model.GitLocalChanges, pullIt, func(w *gitWorld) error { w.write(map[string]string{"new": "mine"}); return nil }, "repo/new"},
		"an ignored file in the way": {model.GitLocalChanges, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/info/exclude": "new\n", "new": "mine"})
			return nil
		}, "repo/new"},
		"an ignored file in a directory in the way": {model.GitLocalChanges, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/info/exclude": "*.log\n", "new/x.log": "mine"})
			return nil
		}, "repo/new"},
		"an ignored file with the same content": {model.GitLocalChanges, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/info/exclude": "new\n", "new": "n\n"})
			return nil
		}, "repo/new"},
		"an ignored file where a directory comes": {model.GitLocalChanges, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/info/exclude": "deep\n", "deep": "mine"})
			return nil
		}, "repo/deep"},
		"commits of its own": {model.GitDiverged, pullIt, func(w *gitWorld) error { w.commit("mine", map[string]string{"m": "1"}); return nil }, ""},
		"a merge that is not finished": {model.GitLocalChanges, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/MERGE_HEAD": w.git("rev-parse", "HEAD") + "\n"})
			return nil
		}, "MERGE_HEAD"},
		"another git at work": {model.GitBusy, pullIt, func(w *gitWorld) error { w.write(map[string]string{".git/index.lock": ""}); return nil }, ""},
		"another branch":      {model.GitOtherBranch, model.GitRequest{Do: model.GitDoPull, Branch: "dev"}, func(w *gitWorld) error { return nil }, "main"},
		"a detached HEAD":     {model.GitOtherBranch, model.GitRequest{Do: model.GitDoPull, Branch: "main"}, func(w *gitWorld) error { w.git("checkout", "-q", "--detach"); return nil }, ""},
		"no upstream":         {model.GitNoUpstream, pullIt, func(w *gitWorld) error { w.git("branch", "--unset-upstream"); return nil }, ""},
		"a branch that is gone from origin": {model.GitNoUpstream, pullIt, func(w *gitWorld) error {
			w.git("config", "branch.main.merge", "refs/heads/nothing")
			return nil
		}, "nothing"},
		"a refspec for a branch": {model.GitNoUpstream, pullIt, func(w *gitWorld) error {
			w.git("config", "branch.main.merge", "refs/heads/main:refs/heads/x")
			return nil
		}, ""},
		"a commit of nobody": {model.GitNoCommit, model.GitRequest{Do: model.GitDoPull, Rev: strings.Repeat("0123456789", 4)}, func(w *gitWorld) error { return nil }, ""},
		"a filter": {model.GitFilters, pullIt, func(w *gitWorld) error {
			w.origin.Commit(w.t, map[string]string{".gitattributes": "*.psd filter=lfs\n", "x.psd": "pointer\n"}, "lfs")
			return nil
		}, "git-lfs"},
		"a filter of this checkout": {model.GitFilters, pullIt, func(w *gitWorld) error {
			w.write(map[string]string{".git/info/attributes": "new filter=x\n"})
			return nil
		}, "repo/new"},
		"http":    {model.GitUnsupported, pullIt, func(w *gitWorld) error { w.git("remote", "set-url", "origin", w.origin.URL); return nil }, "https"},
		"a file":  {model.GitUnsupported, pullIt, func(w *gitWorld) error { w.git("remote", "set-url", "origin", w.origin.Work); return nil }, "https"},
		"ext":     {model.GitUnsupported, pullIt, func(w *gitWorld) error { w.git("remote", "set-url", "origin", "ext::sh -c x"); return nil }, "https"},
		"ssh":     {model.GitUnsupported, pullIt, func(w *gitWorld) error { w.git("remote", "set-url", "origin", "git@example.com:a/b"); return nil }, "https"},
		"newline": {model.GitUnsupported, pullIt, func(w *gitWorld) error { w.git("remote", "set-url", "origin", w.tls.URL+"/x\n[core]"); return nil }, "https"},
	} {
		t.Run(name, func(t *testing.T) {
			w := pullWorld(t)
			if err := c.set(w); err != nil {
				t.Fatal(err)
			}
			index, _ := os.ReadFile(w.top + "/.git/index")
			refs, files := w.git("for-each-ref"), w.tree()
			said := w.refused(c.code, ".", c.q)
			if !strings.Contains(said, c.say) {
				t.Errorf("%q does not say %q", said, c.say)
			}
			if now, _ := os.ReadFile(w.top + "/.git/index"); string(now) != string(index) {
				t.Error("the index is another one")
			}
			if w.git("for-each-ref") != refs || !maps.Equal(w.tree(), files) {
				t.Errorf("refs or files are not as they were: %v", w.tree())
			}
			if _, err := os.Lstat(w.top + "/.git/" + gitJournal); err == nil {
				t.Error("the journal is left")
			}
		})
	}
}

// pullWorld has a checkout one commit behind origin.
func pullWorld(t *testing.T) *gitWorld {
	w := newGitWorld(t)
	w.origin.Commit(t, map[string]string{"a": "1\n", "other": "1\n"}, "one")
	w.clone()
	w.origin.Commit(t, map[string]string{"a": "2\n", "new": "n\n", "deep/file": "1\n"}, "two")
	return w
}

func TestPullWhileARunIsActive(t *testing.T) {
	w := pullWorld(t)
	workingTree.Lock(t.Context())
	w.refused(model.GitRunActive, ".", pullIt)
	workingTree.Unlock()
	w.ok(".", pullIt, nil)
}

// A run that comes during a pull begins when the pull is over.
func TestARunWaitsForAPull(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HARNESS_CMD", "touch "+root+"/began")
	t.Setenv("HARNESS_INPUT", "")
	t.Setenv("SANDBOX_REPO", "")
	t.Setenv("SANDBOX_REPO_DIR", root)
	t.Setenv("HOME", root)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { _, _ = rw.Write([]byte("[]")) }))
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	ctx, stop := context.WithTimeout(context.Background(), time.Minute)
	defer stop()
	workingTree.Lock(t.Context())
	done := make(chan int, 1)
	c.traces.Store("r1", newRunTrace())
	c.inputs.Store("r1", &inputLog{})
	go func() { done <- execute(ctx, c, &model.Run{ID: "r1", Task: "x"}) }()
	time.Sleep(300 * time.Millisecond)
	_, early := os.Stat(root + "/began")
	workingTree.Unlock()
	<-done
	if early == nil {
		t.Fatal("the harness began during the pull")
	}
	if _, err := os.Stat(root + "/began"); err != nil {
		t.Fatal("the harness did not begin after it")
	}
}

// A run cancelled while it waits for a pull ends at once, and leaves the pull its lock.
func TestARunCancelledWhileItWaitsForAPull(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HARNESS_CMD", "touch "+root+"/began")
	t.Setenv("SANDBOX_REPO", "")
	t.Setenv("SANDBOX_REPO_DIR", root)
	t.Setenv("HOME", root)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		evs := []model.Event{}
		if strings.HasSuffix(r.URL.Path, "/input") {
			evs = []model.Event{{ID: 1, Type: model.EventRunCancel}}
		}
		_ = json.NewEncoder(rw).Encode(evs)
	}))
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	workingTree.Lock(t.Context())
	done := make(chan int, 1)
	go func() { done <- execute(t.Context(), c, &model.Run{ID: "r1", Task: "x"}) }()
	select {
	case code := <-done:
		if code != 1 {
			t.Errorf("exit code %d", code)
		}
	case <-time.After(20 * time.Second):
		t.Error("the cancelled run still waits for the pull")
		workingTree.Unlock()
		<-done
		return
	}
	if workingTree.TryLock() {
		t.Error("the run gave the pull's lock away")
	}
	workingTree.Unlock()
	if _, err := os.Stat(root + "/began"); err == nil {
		t.Error("the harness began")
	}
}

// Credentials in the address go to its host and to no other, and into no message.
func TestPullTakesNoCredentialsElsewhere(t *testing.T) {
	w := pullWorld(t)
	asked := 0
	other := httptest.NewTLSServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { asked++; http.Error(rw, "no", 500) }))
	defer other.Close()
	front := httptest.NewTLSServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.Redirect(rw, r, other.URL+r.URL.RequestURI(), http.StatusFound)
	}))
	defer front.Close()
	w.git("remote", "set-url", "origin", strings.Replace(front.URL, "https://", "https://bot:s3cret@", 1)+"/acme/config.git")
	said := w.refused(model.GitFetchFailed, ".", pullIt)
	if asked != 0 || strings.Contains(said, "s3cret") || strings.Contains(said, "bot") {
		t.Fatalf("the other host was asked %d times; %s", asked, said)
	}
}

// A runner that dies during a pull leaves the checkout somewhere between two commits. The next pull
// puts it right, from wherever it stopped, and loses nothing that was not the pull's own.
func TestPullAfterOneThatWasCutShort(t *testing.T) {
	type state struct {
		*gitWorld
		old, new string
	}
	cut := func(t *testing.T) state {
		w := newGitWorld(t)
		old := w.origin.Commit(t, map[string]string{"a": "old a\n", "big": strings.Repeat("old\n", 100), "gone": "g\n", "same": "s\n", "file": "f\n", "d/in": "1\n"}, "one")
		w.clone()
		gittest.Git(t, w.origin.Work, "rm", "-q", "gone", "file", "d/in")
		next := w.origin.Commit(t, map[string]string{"a": "new a\n", "big": strings.Repeat("new\n", 100), "added/deep/x": "x\n", "file/now/dir": "1\n", "d": "a file\n"}, "two")
		w.git("fetch", "-q", w.origin.URL, "main")
		w.write(map[string]string{".git/" + gitJournal: old + " " + next + "\n"})
		return state{w, old, next}
	}
	midway := func(t *testing.T, s state) {
		if err := errors.Join(os.Remove(s.top+"/gone"), os.Remove(s.top+"/file"), os.RemoveAll(s.top+"/d")); err != nil {
			t.Fatal(err)
		}
		s.write(map[string]string{"a": "new a\n", "big": strings.Repeat("new\n", 40) + "ne", "added/deep/x": "x\n", "file/now/dir": "1\n", "d": "", ".git/index.lock": "half"})
		past := time.Now().Add(-time.Hour)
		if err := os.Chtimes(s.top+"/.git/index.lock", past, past); err != nil {
			t.Fatal(err)
		}
	}
	for name, leave := range map[string]func(t *testing.T, s state){
		"before the first file":  func(t *testing.T, s state) {},
		"among the files":        midway,
		"with the index written": func(t *testing.T, s state) { s.git("read-tree", "-m", "-u", s.old, s.new) },
		"with the branch moved":  func(t *testing.T, s state) { s.git("merge", "-q", "--ff-only", s.new) },
		"with an ignored file new": func(t *testing.T, s state) {
			midway(t, s)
			s.write(map[string]string{".git/info/exclude": "mine\n", "added/mine": "m"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := cut(t)
			leave(t, s)
			var p model.GitPull
			s.ok(".", pullIt, &p)
			if p.To != s.new {
				t.Fatalf("pull = %+v", p)
			}
			s.settled(s.new)
			if name == "with an ignored file new" && s.tree()["added/mine"] != "m" {
				t.Fatal("the ignored file is gone")
			}
		})
	}
	t.Run("back to where it was", func(t *testing.T) {
		s := cut(t)
		before := s.tree()
		midway(t, s)
		g, err := openGit(t.Context(), s.root, ".")
		if err != nil {
			t.Fatal(err)
		}
		defer g.close()
		if err := g.recover(t.Context()); err != nil {
			t.Fatal(err)
		}
		if now := s.tree(); !maps.Equal(now, before) {
			t.Fatalf("files = %v", now)
		}
		s.settled(s.old)
	})
	for name, meddle := range map[string]func(s state){
		"a file changed since": func(s state) { s.write(map[string]string{"a": "mine\n"}) },
		"a new file changed":   func(s state) { s.write(map[string]string{"added/deep/x": "mine\n"}) },
		"something staged": func(s state) {
			_ = os.Remove(s.top + "/.git/index.lock")
			s.write(map[string]string{"m": "m"})
			s.git("add", "m")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := cut(t)
			midway(t, s)
			meddle(s)
			before := s.tree()
			s.refused(model.GitLocalChanges, ".", pullIt)
			if now := s.tree(); !maps.Equal(now, before) {
				t.Fatalf("files = %v", now)
			}
		})
	}
	t.Run("another file changed since", func(t *testing.T) {
		s := cut(t)
		midway(t, s)
		s.write(map[string]string{"same": "mine\n"})
		s.refused(model.GitLocalChanges, ".", pullIt)
		if now := s.tree(); now["same"] != "mine\n" || now["a"] != "old a\n" {
			t.Fatalf("files = %v", now)
		}
	})
	t.Run("a git at work", func(t *testing.T) {
		s := cut(t)
		s.write(map[string]string{".git/index.lock": ""})
		s.refused(model.GitBusy, ".", pullIt)
	})
}

// Git fails among the files (a directory it may not write to): what it had written goes back.
func TestPullThatFailsOnTheWay(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may write anywhere")
	}
	w := newGitWorld(t)
	old := w.origin.Commit(t, map[string]string{"a": "1\n", "ro/x": "1\n"}, "one")
	w.clone()
	w.origin.Commit(t, map[string]string{"a": "2\n", "b/new": "1\n", "ro/y": "1\n"}, "two")
	if err := os.Chmod(w.top+"/ro", 0o555); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(w.top+"/ro", 0o755) //nolint:errcheck
	before := w.tree()
	if said := w.refused("", ".", pullIt); !strings.Contains(said, "ro/y") {
		t.Errorf("the reason is not told: %s", said)
	}
	if now := w.tree(); !maps.Equal(now, before) {
		t.Fatalf("files = %v", now)
	}
	w.settled(old)
	_ = os.Chmod(w.top+"/ro", 0o755)
	w.ok(".", pullIt, nil)
}

// A file in the way is found before the journal is written. A runner that died between the two would
// have its successor take a file with the incoming content for the pull's own, and delete it.
func TestAFileInTheWayIsFoundBeforeTheJournal(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may write anywhere")
	}
	w := pullWorld(t)
	w.write(map[string]string{".git/info/exclude": "new\n", "new": "n\n"})
	if err := os.Chmod(w.top+"/.git", 0o555); err != nil { // no journal can be written
		t.Fatal(err)
	}
	defer os.Chmod(w.top+"/.git", 0o755) //nolint:errcheck
	w.refused(model.GitLocalChanges, ".", pullIt)
}
