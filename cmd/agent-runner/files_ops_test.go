package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// opsRunner serves one blob with content to a runner whose workspace is root.
func opsRunner(t *testing.T, content *string) (c *client, root string, do func(model.FSRequest) model.FSResult) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			b, _ := readAll(r)
			*content = string(b)
			_, _ = w.Write([]byte(`{"name":"out"}`))
			return
		}
		_, _ = w.Write([]byte(*content))
	}))
	t.Cleanup(srv.Close)
	c, root = &client{base: srv.URL, http: srv.Client()}, t.TempDir()
	return c, root, func(req model.FSRequest) model.FSResult {
		t.Helper()
		req.ID, req.Blob, req.Versions = "1", "b", true
		if req.Mode == "" {
			req.Mode = "0644"
		}
		return c.serveFile(t.Context(), root, req)
	}
}

func put(t *testing.T, root, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func content(root, name string) string {
	b, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		return "(" + err.Error() + ")"
	}
	return string(b)
}

func TestAWriteDependsOnTheVersion(t *testing.T) {
	var blob string
	_, root, do := opsRunner(t, &blob)
	put(t, root, "a", "one")

	list := do(model.FSRequest{Op: model.FSList})
	read := do(model.FSRequest{Op: model.FSRead, Path: "a"})
	if !read.OK || read.Version == nil || *read.Version == "" || len(list.Entries) != 1 || list.Entries[0].Version != *read.Version || read.Mode != "0644" || list.Entries[0].Mode != "0644" {
		t.Fatalf("list %+v read %+v", list, read)
	}
	v1 := *read.Version

	blob = "two"
	res := do(model.FSRequest{Op: model.FSPut, Path: "a", IfVersion: &v1})
	if !res.OK || content(root, "a") != "two" || res.Version == nil || *res.Version == v1 {
		t.Fatalf("over its version: %+v %q", res, content(root, "a"))
	}
	v2 := *res.Version
	if again := do(model.FSRequest{Op: model.FSRead, Path: "a"}); *again.Version != v2 {
		t.Errorf("the write says version %s, a read %s", v2, *again.Version)
	}
	blob = "two"
	if res := do(model.FSRequest{Op: model.FSPut, Path: "a", IfVersion: &v1}); !res.OK || *res.Version != v2 {
		t.Errorf("the same write once more: %+v", res)
	}
	refused := func(what, path, version, now, left string) {
		t.Helper()
		blob = "lost"
		res := do(model.FSRequest{Op: model.FSPut, Path: path, IfVersion: &version})
		if res.OK || res.Code != model.FSMismatch || res.Version == nil || *res.Version != now || content(root, "a") != left {
			t.Errorf("%s: %+v, file %q", what, res, content(root, "a"))
		}
	}
	refused("an old version", "a", v1, v2, "two")
	refused("only create, but it exists", "a", "", v2, "two")
	refused("a version of a file that is gone", "gone", v1, "", "two")
	if _, err := os.Stat(filepath.Join(root, "gone")); err == nil {
		t.Error("a refused write made the file")
	}
	blob = "new"
	res = do(model.FSRequest{Op: model.FSPut, Path: "dir/b", IfVersion: new(""), Mode: "0600"})
	if !res.OK || res.Mode != "0600" || content(root, "dir/b") != "new" {
		t.Errorf("create: %+v", res)
	}
	if left, _ := filepath.Glob(filepath.Join(root, "*.tmp")); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}

	// What the agent does past the API gives another version too.
	now := func() string { return *do(model.FSRequest{Op: model.FSRead, Path: "a"}).Version }
	for what, change := range map[string]func(){
		"the same size and time": func() {
			fi, _ := os.Stat(filepath.Join(root, "a"))
			put(t, root, "a", "owt")
			_ = os.Chtimes(filepath.Join(root, "a"), fi.ModTime(), fi.ModTime())
		},
		"permissions": func() { _ = os.Chmod(filepath.Join(root, "a"), 0o755) },
	} {
		before := now()
		time.Sleep(20 * time.Millisecond) // more than a tick of the kernel's clock
		if change(); now() == before {
			t.Errorf("%s changed, the version did not", what)
		}
	}
}

func TestDelete(t *testing.T) {
	var blob string
	_, root, do := opsRunner(t, &blob)
	outside := t.TempDir()
	put(t, outside, "kept", "k")
	for _, f := range []string{"a", "b", "full/x", "tree/y/z"} {
		put(t, root, f, f)
	}
	_ = os.Mkdir(filepath.Join(root, "empty"), 0o755)
	for name, to := range map[string]string{"link": "b", "out": outside, "tree/out": outside} {
		if err := os.Symlink(to, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	old := "0123"
	for _, tc := range []struct {
		req  model.FSRequest
		code string // "ok": it is gone
	}{
		{model.FSRequest{Path: "a", IfVersion: &old}, model.FSMismatch},
		{model.FSRequest{Path: "a"}, "ok"},
		{model.FSRequest{Path: "a"}, model.FSNotFound},
		{model.FSRequest{Path: "link"}, "ok"},
		{model.FSRequest{Path: "empty"}, "ok"},
		{model.FSRequest{Path: "full"}, model.FSNotEmpty},
		{model.FSRequest{Path: "full/x/y"}, model.FSInvalid},
		{model.FSRequest{Path: "tree", Recursive: true, IfVersion: &old}, model.FSInvalid},
		{model.FSRequest{Path: "tree", Recursive: true}, "ok"},
		{model.FSRequest{Path: "out/kept"}, model.FSInvalid},
		{model.FSRequest{Path: "out/kept", Recursive: true}, model.FSInvalid},
		{model.FSRequest{Path: "../" + filepath.Base(outside), Recursive: true}, model.FSInvalid},
		{model.FSRequest{Path: "out", Recursive: true}, "ok"},
		{model.FSRequest{Path: "", Recursive: true}, model.FSInvalid},
		{model.FSRequest{Path: "/workspace/", Recursive: true}, model.FSInvalid},
	} {
		tc.req.Op = model.FSDelete
		res := do(tc.req)
		if tc.code != "ok" {
			if res.OK || res.Code != tc.code {
				t.Errorf("%+v: %+v, want %s", tc.req, res, tc.code)
			}
			continue
		}
		if _, err := os.Lstat(filepath.Join(root, tc.req.Path)); !res.OK || err == nil {
			t.Errorf("%+v: %+v, still there: %v", tc.req, res, err == nil)
		}
	}
	if content(root, "b") != "b" || content(root, "full/x") != "full/x" || content(outside, "kept") != "k" {
		t.Error("something else was deleted")
	}
}

func TestMove(t *testing.T) {
	var blob string
	_, root, do := opsRunner(t, &blob)
	outside := t.TempDir()
	for _, f := range []string{"a", "b", "dir/x", "other/y"} {
		put(t, root, f, f)
	}
	_ = os.Symlink(outside, filepath.Join(root, "out"))
	_ = os.Symlink("nowhere", filepath.Join(root, "dangling"))
	_ = os.Symlink("b", filepath.Join(root, "link"))
	old := "0123"
	for _, tc := range []struct{ from, to, version, code string }{
		{"a", "b", "", model.FSTargetExists},
		{"a", "a", "", model.FSTargetExists},
		{"a", "dangling", "", model.FSTargetExists},
		{"dir", "other", "", model.FSTargetExists},
		{"dir", "dir/sub/dir", "", model.FSInvalid},
		{"gone", "c", "", model.FSNotFound},
		{"a", "out/a", "", model.FSInvalid},
		{"out/a", "c", "", model.FSInvalid},
		{"a", "../a", "", model.FSInvalid},
		{"a", "", "", model.FSInvalid},
		{"", "c", "", model.FSInvalid},
		{"a", "c", old, model.FSMismatch},
	} {
		req := model.FSRequest{Op: model.FSMove, Path: tc.from, To: tc.to}
		if tc.version != "" {
			req.IfVersion = &tc.version
		}
		if res := do(req); res.OK || res.Code != tc.code {
			t.Errorf("%+v: %+v", tc, res)
		}
	}
	for _, f := range []string{"a", "b", "dir/x", "other/y"} {
		if content(root, f) != f {
			t.Fatalf("a refused move changed %s: %s", f, content(root, f))
		}
	}
	version := *do(model.FSRequest{Op: model.FSRead, Path: "a"}).Version
	res := do(model.FSRequest{Op: model.FSMove, Path: "a", To: "new/place/a", IfVersion: &version})
	if !res.OK || content(root, "new/place/a") != "a" || res.Version == nil || *res.Version != *do(model.FSRequest{Op: model.FSRead, Path: "new/place/a"}).Version {
		t.Errorf("a file: %+v", res)
	}
	if res := do(model.FSRequest{Op: model.FSMove, Path: "dir", To: "other/dir"}); !res.OK || content(root, "other/dir/x") != "dir/x" {
		t.Errorf("a directory: %+v", res)
	}
	if res := do(model.FSRequest{Op: model.FSMove, Path: "link", To: "link2"}); !res.OK || content(root, "b") != "b" {
		t.Errorf("a link: %+v", res)
	}
	if to, _ := os.Readlink(filepath.Join(root, "link2")); to != "b" {
		t.Errorf("the link points to %q", to)
	}
	if left, _ := os.ReadDir(outside); len(left) != 0 {
		t.Errorf("outside: %v", left)
	}
}

func TestTheLimitIsTheServers(t *testing.T) {
	var blob string
	_, root, do := opsRunner(t, &blob)
	put(t, root, "a", "12345678")
	if res := do(model.FSRequest{Op: model.FSRead, Path: "a", MaxBytes: 7}); res.Code != model.FSTooLarge {
		t.Errorf("read: %+v", res)
	}
	if res := do(model.FSRequest{Op: model.FSRead, Path: "a", MaxBytes: 8}); !res.OK || blob != "12345678" {
		t.Errorf("read: %+v", res)
	}
	if res := do(model.FSRequest{Op: model.FSPut, Path: "a", MaxBytes: 7}); res.Code != model.FSTooLarge || content(root, "a") != "12345678" {
		t.Errorf("write: %+v", res)
	}
	blob = strings.Repeat("x", maxFileBytes+1)
	if res := do(model.FSRequest{Op: model.FSPut, Path: "big", MaxBytes: 25 << 20}); !res.OK || res.Size != maxFileBytes+1 {
		t.Errorf("over the old limit: %+v", res)
	}
	put(t, root, "none", "")
	if res := do(model.FSRequest{Op: model.FSRead, Path: "none"}); !res.OK || blob != "" {
		t.Errorf("an empty file: %+v", res)
	}
}

// A control plane of an older release refuses an answer with a field it does not know.
func TestAnswersToAnOlderControlPlane(t *testing.T) {
	var blob string
	c, root, _ := opsRunner(t, &blob)
	put(t, root, "a", "one")
	for _, req := range []model.FSRequest{
		{Op: model.FSList}, {Op: model.FSRead, Path: "a"}, {Op: model.FSWrite, Path: "a", Blob: "b"},
		{Op: model.FSRead, Path: "gone"}, {Op: model.FSRead, Path: "../x"}, {Op: model.FSList, Path: "a"},
	} {
		b, _ := json.Marshal(c.serveFile(t.Context(), root, req))
		for _, field := range []string{`"version"`, `"mode"`, `"code"`} {
			if strings.Contains(string(b), field) {
				t.Errorf("%s %q: %s", req.Op, req.Path, b)
			}
		}
	}
}

// An answer that did not get through is sent again when the request comes again; the renaming is not
// done again, which would find its own result in the way. And a blob is asked for again while the
// control plane has no memory for it.
func TestARequestThatComesAgainIsNotDoneAgain(t *testing.T) {
	root := t.TempDir()
	put(t, root, "a", "a")
	var polls, posts, blobs atomic.Int32
	answers := make(chan model.FSResult, 10)
	event := func(id int64, req model.FSRequest) model.Event {
		b, _ := json.Marshal(req)
		return model.Event{ID: id, Data: string(b)}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/agent/fs/requests" && polls.Add(1) <= 3:
			_ = json.NewEncoder(w).Encode([]model.Event{event(1, model.FSRequest{ID: "m", Op: model.FSMove, Path: "a", To: "b", Versions: true}),
				event(2, model.FSRequest{ID: "w", Op: model.FSPut, Path: "c", Blob: "x", Versions: true})})
		case r.URL.Path == "/agent/fs/requests":
			<-r.Context().Done()
		case r.URL.Path == "/agent/fs/results":
			var res model.FSResult
			_ = json.NewDecoder(r.Body).Decode(&res)
			if res.Request == "m" && posts.Add(1) <= 5 { // as often as one answer is tried
				http.Error(w, "no", http.StatusBadGateway)
				return
			}
			answers <- res
		case blobs.Add(1) <= 2:
			http.Error(w, "busy", http.StatusServiceUnavailable)
		default:
			_, _ = w.Write([]byte("content"))
		}
	}))
	defer srv.Close()
	ctx, stop := context.WithCancel(t.Context())
	defer srv.CloseClientConnections()
	defer stop()
	go serveFiles(ctx, &client{base: srv.URL, http: srv.Client()}, root)
	for _, id := range []string{"m", "w"} {
		select {
		case res := <-answers:
			if res.Request != id || !res.OK {
				t.Fatalf("%s: %+v", id, res)
			}
		case <-time.After(time.Minute):
			t.Fatalf("no answer to %s", id)
		}
	}
	if content(root, "b") != "a" || content(root, "c") != "content" {
		t.Error("not done")
	}
}
