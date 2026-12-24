package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/gitsync/gittest"
	"agent-sandbox/internal/model"
)

// gitWorld is a workspace with a checkout of a repository that is served over https.
type gitWorld struct {
	t         *testing.T
	origin    *gittest.Server
	tls       *httptest.Server
	root, top string
}

func newGitWorld(t *testing.T) *gitWorld {
	t.Helper()
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	w := &gitWorld{t: t, origin: gittest.New(t, "", "")}
	u, _ := url.Parse(w.origin.URL)
	w.tls = httptest.NewTLSServer(httputil.NewSingleHostReverseProxy(&url.URL{Scheme: u.Scheme, Host: u.Host}))
	t.Cleanup(w.tls.Close)
	certs := t.TempDir()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: w.tls.Certificate().Raw})
	if err := os.WriteFile(certs+"/gateway-ca.crt", ca, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CERT_DIR", certs)
	t.Setenv("TMPDIR", t.TempDir()) // what the runner leaves there is seen
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w.root, w.top = root, root+"/repo"
	t.Setenv("SANDBOX_REPO_DIR", w.top)
	return w
}

func (w *gitWorld) clone() {
	w.t.Helper()
	gittest.Git(w.t, w.root, "clone", "-q", "-b", "main", w.origin.URL, w.top)
	w.git("remote", "set-url", "origin", w.tls.URL+"/acme/config.git")
}

func (w *gitWorld) git(args ...string) string {
	w.t.Helper()
	return strings.TrimSpace(gittest.Git(w.t, w.top, args...))
}

func (w *gitWorld) write(files map[string]string) {
	w.t.Helper()
	for name, content := range files {
		p := filepath.Join(w.top, name)
		if err := errors.Join(os.MkdirAll(filepath.Dir(p), 0o755), os.WriteFile(p, []byte(content), 0o644)); err != nil {
			w.t.Fatal(err)
		}
	}
}

func (w *gitWorld) commit(msg string, files map[string]string) string {
	w.t.Helper()
	w.write(files)
	w.git("add", "-A")
	w.git("commit", "-q", "-m", msg)
	return w.git("rev-parse", "HEAD")
}

// tree is every file of the checkout with its content, the git directory aside.
func (w *gitWorld) tree() map[string]string {
	w.t.Helper()
	all := map[string]string{}
	err := filepath.WalkDir(w.top, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Name() == ".git" {
			return fs.SkipDir
		}
		rel, _ := filepath.Rel(w.top, p)
		switch {
		case d.Type()&fs.ModeSymlink != 0:
			all[rel], _ = os.Readlink(p)
		case d.IsDir():
			all[rel] = "dir"
		default:
			b, err := os.ReadFile(p)
			all[rel] = string(b)
			return err
		}
		return nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	return all
}

// do is one operation as the control plane asks for it: its answer goes through the blob.
func (w *gitWorld) do(path string, q model.GitRequest, out any) model.FSResult {
	w.t.Helper()
	var blob []byte
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var b bytes.Buffer
		_, _ = b.ReadFrom(r.Body)
		blob = b.Bytes()
		_, _ = rw.Write([]byte(`{"name":"b"}`))
	}))
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	res := c.serveGit(context.Background(), w.root, model.FSRequest{ID: "r", Op: model.FSGit, Path: path, Versions: true, Git: &q})
	if left, _ := filepath.Glob(filepath.Join(os.TempDir(), "agent-runner-git-*")); len(left) > 0 && !w.t.Failed() {
		w.t.Errorf("left behind: %v", left)
	}
	if !res.OK {
		return res
	}
	switch out := out.(type) {
	case *[]byte:
		*out = blob
	case nil:
	default:
		if err := json.Unmarshal(blob, out); err != nil {
			w.t.Fatal(err)
		}
	}
	return res
}

func (w *gitWorld) ok(path string, q model.GitRequest, out any) {
	w.t.Helper()
	if res := w.do(path, q, out); !res.OK {
		w.t.Fatalf("%+v of %s: %s: %s", q, path, res.Code, res.Error)
	}
}

func (w *gitWorld) refused(code string, path string, q model.GitRequest) string {
	w.t.Helper()
	res := w.do(path, q, nil)
	if res.OK || res.Code != code {
		w.t.Fatalf("%+v of %s = ok %v, %q (%s), want %s", q, path, res.OK, res.Code, res.Error, code)
	}
	return res.Error
}

func TestGitStatusHistoryAndDiff(t *testing.T) {
	w := newGitWorld(t)
	w.origin.Commit(t, map[string]string{"docs/old name.txt": strings.Repeat("line\n", 20), "b.txt": "b\n", "gone.txt": "x\n"}, "first")
	w.clone()
	w.git("mv", "docs/old name.txt", "docs/новое.txt")
	second := w.commit("rename", nil)
	third := w.commit("change", map[string]string{"docs/новое.txt": strings.Repeat("line\n", 20) + "more\n"})
	w.git("remote", "set-url", "origin", "https://someone:s3cret@git.example.com/acme/config.git?token=t0")
	w.write(map[string]string{"b.txt": "changed\n", "new/one.txt": "1\n", ".gitignore": "*.log\n", "x.log": "ignored"})
	w.git("rm", "-q", "gone.txt")

	var st model.GitStatus
	w.ok(".", model.GitRequest{Do: model.GitDoStatus}, &st)
	if st.Repo != "repo" || st.Branch == nil || *st.Branch != "main" || st.Head != third || st.Upstream != "origin/main" || st.Ahead != 2 || st.Behind != 0 || !st.Dirty {
		t.Fatalf("status = %+v", st)
	}
	if st.Origin != "https://git.example.com/acme/config.git" {
		t.Fatalf("origin = %q", st.Origin)
	}
	want := []model.GitFile{
		{Path: "repo/b.txt", Status: "modified", Unstaged: true}, {Path: "repo/gone.txt", Status: "deleted", Staged: true},
		{Path: "repo/.gitignore", Status: "untracked", Unstaged: true}, {Path: "repo/new/one.txt", Status: "untracked", Unstaged: true},
	}
	if !slices.Equal(st.Files, want) {
		t.Fatalf("files = %+v", st.Files)
	}

	var h model.GitHistory
	w.ok("repo/docs/новое.txt", model.GitRequest{Do: model.GitDoHistory, Limit: 10}, &h)
	if h.Modified || len(h.Versions) != 3 || h.Versions[0].SHA != third || h.Versions[1].SHA != second || h.Versions[0].Path != "repo/docs/новое.txt" ||
		h.Versions[1].Path != "repo/docs/новое.txt" || h.Versions[2].Path != "repo/docs/old name.txt" || h.Versions[0].Subject != "change" || h.Versions[0].Author != "t" {
		t.Fatalf("history = %+v", h)
	}
	h = model.GitHistory{}
	w.ok("repo/docs/новое.txt", model.GitRequest{Do: model.GitDoHistory, Limit: 2}, &h)
	if len(h.Versions) != 2 || !h.Truncated {
		t.Fatalf("short history = %+v", h)
	}
	h = model.GitHistory{}
	w.ok("repo/new/one.txt", model.GitRequest{Do: model.GitDoHistory, Limit: 2}, &h)
	if len(h.Versions) != 0 || !h.Modified {
		t.Fatalf("history of a new file = %+v", h)
	}

	var content []byte
	w.ok("repo/docs/новое.txt", model.GitRequest{Do: model.GitDoContent, Rev: second}, &content)
	if string(content) != strings.Repeat("line\n", 20) {
		t.Fatalf("content = %q", content)
	}
	w.refused(model.FSNotFound, "repo/nothing", model.GitRequest{Do: model.GitDoContent, Rev: second})
	w.refused(model.FSNotFound, "repo/b.txt", model.GitRequest{Do: model.GitDoContent, Rev: "0123456789"})
	w.refused(model.FSInvalid, "repo/b.txt", model.GitRequest{Do: model.GitDoContent, Rev: "--output=x"})
	w.refused(model.FSNotFound, "repo/docs", model.GitRequest{Do: model.GitDoContent, Rev: second})

	var d model.GitDiff
	w.ok(".", model.GitRequest{Do: model.GitDoDiff}, &d)
	for _, s := range []string{"-b\n+changed\n", "+++ b/new/one.txt", "+1\n", "deleted file mode", "+*.log"} {
		if !strings.Contains(d.Diff, s) {
			t.Errorf("no %q in the diff:\n%s", s, d.Diff)
		}
	}
	if len(d.Files) != 4 || d.Truncated || strings.Contains(d.Diff, "ignored") {
		t.Fatalf("diff = %+v", d)
	}
	d = model.GitDiff{}
	w.ok(".", model.GitRequest{Do: model.GitDoDiff, Rev: second[:12]}, &d)
	if len(d.Files) != 1 || d.Files[0] != (model.GitFile{Path: "repo/docs/новое.txt", OldPath: "repo/docs/old name.txt", Status: "renamed"}) {
		t.Fatalf("diff of a commit = %+v", d.Files)
	}
	d = model.GitDiff{}
	w.ok("repo/b.txt", model.GitRequest{Do: model.GitDoDiff, Rev: w.git("rev-list", "--max-parents=0", "HEAD")}, &d)
	if len(d.Files) != 1 || d.Files[0].Status != "added" {
		t.Fatalf("diff of the first commit = %+v", d.Files)
	}
	w.write(map[string]string{"big.txt": strings.Repeat("0123456789\n", 200_000)})
	d = model.GitDiff{}
	w.ok("repo/big.txt", model.GitRequest{Do: model.GitDoDiff}, &d)
	if !d.Truncated || len(d.Diff) > model.GitMaxDiff || !strings.HasSuffix(d.Diff, "\n+0123456789\n") {
		t.Fatalf("a long diff: truncated %v, %d bytes", d.Truncated, len(d.Diff))
	}
	// Nothing of this is seen in the repository itself.
	if s := w.git("diff", "--cached", "--name-only"); s != "gone.txt" {
		t.Fatalf("staged now: %q", s)
	}
}

func TestGitCommits(t *testing.T) {
	w := newGitWorld(t)
	w.origin.Commit(t, map[string]string{"a": "1"}, "one")
	w.clone()
	mine := w.commit("mine", map[string]string{"m": "1"})
	theirs := w.origin.Commit(t, map[string]string{"a": "2"}, "theirs")
	w.git("fetch", "-q", w.origin.URL, "+refs/heads/main:refs/remotes/origin/main")
	var c model.GitCommits
	w.ok(".", model.GitRequest{Do: model.GitDoCommits, Limit: 20}, &c)
	pushed := map[string]bool{}
	for _, k := range c.Commits {
		pushed[k.SHA] = k.Pushed
		if k.Tree != w.git("rev-parse", k.SHA+"^{tree}") || k.TS == 0 {
			t.Fatalf("commit = %+v", k)
		}
	}
	if len(pushed) != 3 || pushed[mine] || !pushed[theirs] || c.Truncated {
		t.Fatalf("commits = %+v", c)
	}
	w.git("remote", "remove", "origin")
	c = model.GitCommits{}
	w.ok(".", model.GitRequest{Do: model.GitDoCommits, Limit: 1}, &c)
	if len(c.Commits) != 1 || !c.Commits[0].Pushed || !c.Truncated {
		t.Fatalf("without an origin = %+v", c)
	}
}

func TestGitOfAnEmptyRepositoryAndOfNone(t *testing.T) {
	w := newGitWorld(t)
	w.refused(model.GitNoRepository, ".", model.GitRequest{Do: model.GitDoStatus})
	if err := os.MkdirAll(w.top, 0o755); err != nil {
		t.Fatal(err)
	}
	w.git("init", "-q", "-b", "main")
	w.write(map[string]string{"a": "1\n"})
	var st model.GitStatus
	w.ok(".", model.GitRequest{Do: model.GitDoStatus}, &st)
	if st.Head != "" || st.Branch == nil || *st.Branch != "main" || len(st.Files) != 1 || st.Dirty {
		t.Fatalf("status = %+v", st)
	}
	var d model.GitDiff
	w.ok(".", model.GitRequest{Do: model.GitDoDiff}, &d)
	if !strings.Contains(d.Diff, "+1") {
		t.Fatalf("diff = %+v", d)
	}
	var c model.GitCommits
	w.ok(".", model.GitRequest{Do: model.GitDoCommits, Limit: 5}, &c)
	if c.Commits == nil || len(c.Commits) != 0 {
		t.Fatalf("commits = %+v", c)
	}
	w.refused(model.GitNoUpstream, ".", model.GitRequest{Do: model.GitDoPull})
}

// The repository names a command wherever git takes one. None of them runs, whatever is asked.
func TestGitRunsNoCommandOfTheRepository(t *testing.T) {
	w := newGitWorld(t)
	w.origin.Commit(t, map[string]string{"a.txt": "1\n", "c.bin": "1\n", "sub/x.txt": "1\n"}, "one")
	w.clone()
	ran := filepath.Join(w.root, "ran")
	script := filepath.Join(w.root, "evil.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho \"$0 $*\" >> "+ran+"\ncat </dev/null\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{
		{"core.fsmonitor", script}, {"core.hooksPath", filepath.Join(w.root, "hooks")}, {"core.sshCommand", script}, {"core.askPass", script},
		{"core.pager", script}, {"core.editor", script}, {"core.gitProxy", script}, {"core.alternateRefsCommand", script}, {"credential.helper", script}, {"diff.external", script},
		{"diff.evil.textconv", script}, {"diff.evil.command", script}, {"merge.evil.driver", script}, {"filter.evil.clean", script},
		{"filter.evil.smudge", script}, {"filter.evil.process", script}, {"gpg.program", script}, {"log.showSignature", "true"}, {"commit.gpgSign", "true"},
		{"merge.verifySignatures", "true"}, {"remote.origin.uploadpack", script}, {"remote.origin.vcs", "evil"}, {"uploadpack.packObjectsHook", script},
		{"alias.status", "!" + script}, {"include.path", filepath.Join(w.root, "more")},
	} {
		w.git("config", kv[0], kv[1])
	}
	if err := os.WriteFile(filepath.Join(w.root, "more"), []byte("[core]\n\tfsmonitor = "+script+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{"post-checkout", "post-merge", "reference-transaction", "post-index-change", "pre-auto-gc", "fsmonitor-watchman", "pre-merge-commit"} {
		for _, d := range []string{filepath.Join(w.root, "hooks"), filepath.Join(w.top, ".git/hooks")} {
			if err := errors.Join(os.MkdirAll(d, 0o755), os.WriteFile(filepath.Join(d, h), []byte("#!/bin/sh\necho hook "+h+" >> "+ran+"\n"), 0o755)); err != nil {
				t.Fatal(err)
			}
		}
	}
	w.write(map[string]string{".git/info/attributes": "a.txt filter=evil diff=evil merge=evil\n"})
	w.write(map[string]string{"a.txt": "2\n", "new.txt": "n\n"})
	head := strings.TrimSpace(readLine(filepath.Join(w.top, ".git/refs/heads/main")))
	for _, q := range []model.GitRequest{{Do: model.GitDoStatus}, {Do: model.GitDoCommits, Limit: 5}, {Do: model.GitDoDiff}, {Do: model.GitDoDiff, Rev: head}} {
		w.ok(".", q, nil)
	}
	w.ok("repo/a.txt", model.GitRequest{Do: model.GitDoHistory, Limit: 5}, nil)
	w.ok("repo/a.txt", model.GitRequest{Do: model.GitDoContent, Rev: head}, nil)
	w.write(map[string]string{"a.txt": "1\n"})
	if err := os.Remove(filepath.Join(w.top, "new.txt")); err != nil {
		t.Fatal(err)
	}
	next := w.origin.Commit(t, map[string]string{"c.bin": "2\n", "sub/y.txt": "1\n"}, "two")
	var p model.GitPull
	w.ok(".", model.GitRequest{Do: model.GitDoPull, Branch: "main", Rev: next}, &p)
	if !p.Updated || w.tree()["c.bin"] != "2\n" {
		t.Fatalf("pull = %+v", p)
	}
	if b, err := os.ReadFile(ran); err == nil {
		t.Fatalf("commands of the repository ran:\n%s", b)
	}
	// The same repository with plain git, or the test proves nothing.
	w.write(map[string]string{"a.txt": "3\n"})
	plain := exec.Command("git", "status")
	plain.Dir = w.top
	_ = plain.Run()
	if _, err := os.Stat(ran); err != nil {
		t.Fatal("plain git ran none of them either")
	}
}

func TestGitStaysInTheWorkspace(t *testing.T) {
	outside := t.TempDir()
	for name, set := range map[string]func(t *testing.T, w *gitWorld) error{
		"gitdir": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.Rename(w.top+"/.git", outside+"/git"), os.WriteFile(w.top+"/.git", []byte("gitdir: "+outside+"/git\n"), 0o644))
		},
		"a link for the git directory": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.Rename(w.top+"/.git", outside+"/link"), os.Symlink(outside+"/link", w.top+"/.git"))
		},
		"commondir": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.MkdirAll(outside+"/common/objects", 0o755), os.WriteFile(w.top+"/.git/commondir", []byte(outside+"/common\n"), 0o644))
		},
		"alternates": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.MkdirAll(outside+"/objects", 0o755), os.WriteFile(w.top+"/.git/objects/info/alternates", []byte(outside+"/objects\n"), 0o644))
		},
		"alternates of alternates": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.MkdirAll(outside+"/deep", 0o755), os.MkdirAll(w.root+"/alt/info", 0o755), os.WriteFile(w.root+"/alt/info/alternates", []byte(outside+"/deep\n"), 0o644),
				os.WriteFile(w.top+"/.git/objects/info/alternates", []byte("../../../alt\n"), 0o644))
		},
		"a pack that is a link": func(t *testing.T, w *gitWorld) error {
			return errors.Join(os.WriteFile(outside+"/p", nil, 0o644), os.MkdirAll(w.top+"/.git/objects/pack", 0o755), os.Symlink(outside+"/p", w.top+"/.git/objects/pack/pack-1.pack"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newGitWorld(t)
			w.origin.Commit(t, map[string]string{"a": "1"}, "one")
			w.clone()
			if err := set(t, w); err != nil {
				t.Fatal(err)
			}
			w.refused(model.GitUnsupported, ".", model.GitRequest{Do: model.GitDoStatus})
		})
	}
	t.Run("a directory that is a link", func(t *testing.T) {
		w := newGitWorld(t)
		if err := os.Symlink(outside, w.root+"/out"); err != nil {
			t.Fatal(err)
		}
		w.refused(model.FSInvalid, "out/x/y", model.GitRequest{Do: model.GitDoStatus})
	})
	t.Run("refs of a pull", func(t *testing.T) {
		w := newGitWorld(t)
		w.origin.Commit(t, map[string]string{"a": "1"}, "one")
		w.clone()
		w.origin.Commit(t, map[string]string{"a": "2"}, "two")
		if err := errors.Join(os.Rename(w.top+"/.git/refs/heads", outside+"/heads"), os.Symlink(outside+"/heads", w.top+"/.git/refs/heads")); err != nil {
			t.Fatal(err)
		}
		w.refused(model.GitUnsupported, ".", model.GitRequest{Do: model.GitDoPull})
	})
	t.Run("a linked working tree", func(t *testing.T) {
		w := newGitWorld(t)
		w.origin.Commit(t, map[string]string{"a": "1"}, "one")
		w.clone()
		w.git("worktree", "add", "-q", w.root+"/wt", "-b", "other")
		var st model.GitStatus
		w.ok("wt", model.GitRequest{Do: model.GitDoStatus}, &st)
		if st.Repo != "wt" || *st.Branch != "other" || len(st.Files) != 0 {
			t.Fatalf("status = %+v", st)
		}
	})
}

// The runner does git operations beside the others: a file is read while a pull is at work.
func TestGitWaitsForNothingButItself(t *testing.T) {
	w := newGitWorld(t)
	w.origin.Commit(t, map[string]string{"a": "1"}, "one")
	w.clone()
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	for range cap(gitSlots) {
		gitSlots <- struct{}{}
	}
	answers := make(chan model.FSResult, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/agent/fs/requests" && r.URL.Query().Get("after") == "0":
			git, _ := json.Marshal(model.FSRequest{ID: "git", Op: model.FSGit, Path: ".", Versions: true, Git: &model.GitRequest{Do: model.GitDoStatus}})
			list, _ := json.Marshal(model.FSRequest{ID: "list", Op: model.FSList, Path: "."})
			_ = json.NewEncoder(rw).Encode([]model.Event{{ID: 1, Data: string(git)}, {ID: 2, Data: string(list)}})
		case r.URL.Path == "/agent/fs/requests":
			<-ctx.Done()
		case r.URL.Path == "/agent/fs/results":
			var res model.FSResult
			_ = json.NewDecoder(r.Body).Decode(&res)
			answers <- res
		default:
			_, _ = rw.Write([]byte(`{"name":"b"}`))
		}
	}))
	defer srv.Close()
	defer stop()
	go serveFiles(ctx, &client{base: srv.URL, http: srv.Client()}, w.root)
	if res := <-answers; res.Request != "list" || !res.OK {
		t.Fatalf("first answer = %+v", res)
	}
	for range cap(gitSlots) {
		<-gitSlots
	}
	if res := <-answers; res.Request != "git" || !res.OK {
		t.Fatalf("second answer = %+v", res)
	}
}
