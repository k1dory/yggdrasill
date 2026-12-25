package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"mime/multipart"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// uploadsWorld is a pod with a workspace in memory whose runner does what agent-runner does.
type uploadsWorld struct {
	*round2Pod
	t     *testing.T
	old   bool   // a runner that knows no conditions
	fail  string // the path that cannot be written
	chat  string
	wrote func() // after a write
	mu    sync.Mutex
	files map[string]string
	modes map[string]string
	n     int
	vers  map[string]string
}

func newUploadsWorld(t *testing.T, files map[string]string) *uploadsWorld {
	w := &uploadsWorld{t: t, files: files, modes: map[string]string{}, vers: map[string]string{}}
	ready := make(chan struct{})
	w.round2Pod, _ = filesPod(t, func(req model.FSRequest) model.FSResult { <-ready; return w.answer(req) })
	close(ready)
	return w
}

func (w *uploadsWorld) answer(req model.FSRequest) model.FSResult {
	w.mu.Lock()
	defer w.mu.Unlock()
	is, there := w.files[req.Path]
	switch {
	case w.old && req.Op != model.FSList && req.Op != model.FSWrite:
		return model.FSResult{Error: model.FSUnknownOp + req.Op}
	case req.Op == model.FSList:
		res := model.FSResult{OK: true}
		for p := range w.files {
			if path.Dir(p) == req.Path {
				res.Entries = append(res.Entries, model.FSEntry{Path: p, Type: "file"})
			}
		}
		if len(res.Entries) == 0 {
			return model.FSResult{Error: "open uploads: no such file or directory"}
		}
		return res
	case req.Op == model.FSDelete:
		if there && w.vers[req.Path] != *req.IfVersion {
			return model.FSResult{Error: "changed", Code: model.FSMismatch, Version: new(w.vers[req.Path])}
		}
		delete(w.files, req.Path)
		return model.FSResult{OK: true}
	}
	if req.Path == w.fail {
		return model.FSResult{Error: "no space left on device"}
	}
	_, raw := call(w.t, "GET", w.s.gateway.URL+"/agent/blobs/"+req.Blob, "", nil, w.cert)
	if there && req.IfVersion != nil && is != string(raw) {
		return model.FSResult{Error: "there is a file", Code: model.FSMismatch, Version: new(w.vers[req.Path])}
	}
	if w.wrote != nil {
		w.wrote()
	}
	w.n++
	w.files[req.Path], w.modes[req.Path], w.vers[req.Path] = string(raw), req.Mode, "v"+strconv.Itoa(w.n)
	if w.old {
		return model.FSResult{OK: true, Size: int64(len(raw))}
	}
	return model.FSResult{OK: true, Size: int64(len(raw)), Version: new(w.vers[req.Path])}
}

func (w *uploadsWorld) now() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return maps.Clone(w.files)
}

// send sends a message with attachments, name and content in turn.
func (w *uploadsWorld) send(key string, files ...string) (int, MessageResponse, http.Header) {
	w.t.Helper()
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	_ = mw.WriteField("text", "look")
	if w.chat != "" {
		_ = mw.WriteField("chat", w.chat)
	}
	for i := 0; i < len(files); i += 2 {
		f, _ := mw.CreateFormFile("file", files[i])
		_, _ = f.Write([]byte(files[i+1]))
	}
	_ = mw.Close()
	h := map[string]string{"Content-Type": mw.FormDataContentType()}
	if key != "" {
		h["Idempotency-Key"] = key
	}
	resp, raw := call(w.t, "POST", w.s.platform.URL+"/v1/sandboxes/"+w.sb.ID+"/messages", "t0k", b.String(), h)
	var out MessageResponse
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode >= 300 {
		w.t.Logf("%d %s", resp.StatusCode, raw)
	}
	return resp.StatusCode, out, resp.Header
}

// told is everything the agent was told: tasks and input.
func (w *uploadsWorld) told() string {
	w.t.Helper()
	runs, err := w.base.ListRuns(w.t.Context(), w.sb.ID)
	if err != nil {
		w.t.Fatal(err)
	}
	evs, err := w.base.QueryEvents(w.t.Context(), store.Filter{SandboxID: w.sb.ID, Types: []string{model.EventInput}})
	if err != nil {
		w.t.Fatal(err)
	}
	var all strings.Builder
	for _, r := range runs {
		all.WriteString(r.Task + "\n")
	}
	for _, e := range evs {
		all.WriteString(e.Data + "\n")
	}
	return all.String()
}

// An attachment never replaces a file: it gets a name of its own, which answer, workspace and message
// tell alike.
func TestAttachmentsGetNamesOfTheirOwn(t *testing.T) {
	for _, old := range []bool{false, true} {
		w := newUploadsWorld(t, map[string]string{"uploads/a.txt": "first", "uploads/a-2.txt": "second", "uploads/.env": "e"})
		w.old = old
		code, res, _ := w.send("", "a.txt", "third", "b", "b1", "b", "b2", ".env", "e", "x.tar.gz", "x")
		want := []string{"uploads/a-3.txt", "uploads/b", "uploads/b-2", "uploads/.env-2", "uploads/x.tar.gz"}
		if code != 202 || !slices.Equal(res.Files, want) {
			t.Fatalf("old runner %v: %d %v", old, code, res.Files)
		}
		files, told := w.now(), w.told()
		if files["uploads/a.txt"] != "first" || files["uploads/a-3.txt"] != "third" || files["uploads/b"] != "b1" || files["uploads/b-2"] != "b2" {
			t.Fatalf("old runner %v: files = %v", old, files)
		}
		for _, f := range want {
			if !strings.Contains(told, "- /workspace/"+f+"\n") {
				t.Errorf("the agent is not told of %s:\n%s", f, told)
			}
			if w.modes[f] != "0600" {
				t.Errorf("%s: mode %s", f, w.modes[f])
			}
		}
	}
}

func TestAttachmentsOfTwoMessagesAtOnce(t *testing.T) {
	w := newUploadsWorld(t, map[string]string{})
	names := make(chan string, 4)
	for i := range 4 {
		go func() {
			code, res, _ := w.send("", "a.txt", "content "+strconv.Itoa(i))
			if code != 202 || len(res.Files) != 1 {
				t.Errorf("%d %v", code, res.Files)
				names <- ""
				return
			}
			if got := w.now()[res.Files[0]]; got != "content "+strconv.Itoa(i) {
				t.Errorf("%s holds %q, not what message %d sent", res.Files[0], got, i)
			}
			names <- res.Files[0]
		}()
	}
	seen := map[string]bool{}
	for range 4 {
		seen[<-names] = true
	}
	if len(seen) != 4 {
		t.Fatalf("names = %v", seen)
	}
}

// What a refused message had written is deleted again, and nothing else.
func TestAttachmentsOfARefusedMessage(t *testing.T) {
	t.Run("a file that cannot be written", func(t *testing.T) {
		w := newUploadsWorld(t, map[string]string{"uploads/a.txt": "mine"})
		w.fail = "uploads/c.txt"
		if code, _, _ := w.send("", "a.txt", "1", "b.txt", "2", "c.txt", "3"); code != 502 {
			t.Fatalf("status %d", code)
		}
		if files := w.now(); !maps.Equal(files, map[string]string{"uploads/a.txt": "mine"}) {
			t.Fatalf("files = %v", files)
		}
	})
	t.Run("a message that is not taken", func(t *testing.T) {
		w := newUploadsWorld(t, map[string]string{})
		w.chat = "chat_gone"
		if err := w.base.CreateChat(t.Context(), &model.Chat{ID: w.chat, SandboxID: w.sb.ID, CreatedAt: time.Now()}, 10); err != nil {
			t.Fatal(err)
		}
		w.wrote = func() { // the chat is deleted while its file is on the way
			if _, err := w.base.EraseChat(t.Context(), w.sb.ID, w.chat, true); err != nil {
				t.Error(err)
			}
		}
		code, _, _ := w.send("", "a.txt", "1")
		if code != 404 || len(w.now()) != 0 || w.n != 1 {
			t.Fatalf("status %d, files = %v, %d written", code, w.now(), w.n)
		}
	})
	for err, want := range map[error]bool{orchestrator.ErrQuota: true, orchestrator.ErrConflict: true, errors.New("connection reset"): false, orchestrator.ErrTimeout: false} {
		if notSaid(err) != want {
			t.Errorf("notSaid(%v) = %v", err, !want)
		}
	}
}

// Whatever becomes of the attempts under one Idempotency-Key, message, answer and workspace tell the
// same names, and nothing is there twice.
func TestAttachmentsOfARepeatedMessage(t *testing.T) {
	newWorld := func(t *testing.T) (*uploadsWorld, func()) {
		w := newUploadsWorld(t, map[string]string{"uploads/a.txt": "older"})
		var offset atomic.Int64
		w.base.(*store.Memory).SetIdempotencyClock(func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
		return w, func() { offset.Add(int64(store.IdempotencyStale + time.Minute)) }
	}
	want := map[string]string{"uploads/a.txt": "older", "uploads/a-2.txt": "new", "uploads/b.txt": "b"}
	names := []string{"uploads/a-2.txt", "uploads/b.txt"}
	t.Run("the answer was lost", func(t *testing.T) {
		w, _ := newWorld(t)
		w.send("k", "a.txt", "new", "b.txt", "b")
		code, res, h := w.send("k", "a.txt", "new", "b.txt", "b")
		if code != 202 || !slices.Equal(res.Files, names) || h.Get("Idempotency-Replayed") != "true" || !maps.Equal(w.now(), want) {
			t.Fatalf("%d %v, files = %v", code, res.Files, w.now())
		}
	})
	t.Run("the server died after the message", func(t *testing.T) {
		w, age := newWorld(t)
		w.st.putDown.Store(true)
		w.send("k", "a.txt", "new", "b.txt", "b")
		w.st.putDown.Store(false)
		age()
		w.mu.Lock()
		delete(w.files, "uploads/b.txt") // the agent has dealt with it
		w.mu.Unlock()
		code, res, _ := w.send("k", "a.txt", "new", "b.txt", "b")
		if code != 202 || !slices.Equal(res.Files, names) || !maps.Equal(w.now(), map[string]string{"uploads/a.txt": "older", "uploads/a-2.txt": "new"}) {
			t.Fatalf("%d %v, files = %v", code, res.Files, w.now())
		}
		if n := strings.Count(w.told(), "a-2.txt"); n != 1 {
			t.Fatalf("the agent is told %d times:\n%s", n, w.told())
		}
	})
	t.Run("the message could not be said", func(t *testing.T) {
		w, _ := newWorld(t)
		w.st.sayDown.Store(true)
		if code, _, _ := w.send("k", "a.txt", "new", "b.txt", "b"); code != 500 || !maps.Equal(w.now(), want) {
			t.Fatalf("status %d, files = %v", code, w.now()) // it is not known whether it was: they stay
		}
		w.st.sayDown.Store(false)
		code, res, _ := w.send("k", "a.txt", "new", "b.txt", "b")
		if code != 202 || !slices.Equal(res.Files, names) || !maps.Equal(w.now(), want) {
			t.Fatalf("%d %v, files = %v", code, res.Files, w.now())
		}
	})
	// The first attempt writes its files so slowly that a retry takes the key over, and both write.
	overtaken := func(t *testing.T, attempts func(w *uploadsWorld, age func(), send func() chan MessageResponse) (first, retry chan MessageResponse)) {
		w, age := newWorld(t)
		first, retry := attempts(w, age, func() chan MessageResponse {
			answer := make(chan MessageResponse, 1)
			go func() {
				code, res, _ := w.send("k", "a.txt", "new", "b.txt", "b")
				if code != 202 || res.Run == nil {
					t.Errorf("status %d", code)
					res.Run = &model.Run{}
				}
				answer <- res
			}()
			return answer
		})
		a, b := <-first, <-retry
		if t.Failed() {
			return
		}
		if a.Run.ID != b.Run.ID || a.Delivery != b.Delivery || !slices.Equal(a.Files, b.Files) || len(a.Files) != 2 {
			t.Fatalf("the first attempt is told %s %s %v, the retry %s %s %v", a.Run.ID, a.Delivery, a.Files, b.Run.ID, b.Delivery, b.Files)
		}
		files, told := w.now(), w.told()
		if len(files) != 3 || files["uploads/a.txt"] != "older" || files[a.Files[0]] != "new" || files[a.Files[1]] != "b" {
			t.Fatalf("the message names %v, files = %v", a.Files, files)
		}
		if strings.Count(told, "look") != 1 || !strings.Contains(told, a.Files[0]) || !strings.Contains(told, a.Files[1]) {
			t.Fatalf("the agent is told:\n%s", told)
		}
	}
	t.Run("the retry said it while the first attempt wrote its files", func(t *testing.T) {
		overtaken(t, func(w *uploadsWorld, age func(), send func() chan MessageResponse) (first, retry chan MessageResponse) {
			slow := w.st.noting.arm()
			first = send()
			<-slow.here
			age()
			done := send()
			res := <-done
			done <- res
			close(slow.pass)
			return first, done
		})
	})
	t.Run("the first attempt said it after the retry wrote its files", func(t *testing.T) {
		overtaken(t, func(w *uploadsWorld, age func(), send func() chan MessageResponse) (first, retry chan MessageResponse) {
			slow := w.st.noting.arm()
			first = send()
			<-slow.here
			age()
			late := w.st.saying.arm()
			retry = send()
			<-late.here
			close(slow.pass)
			res := <-first
			first <- res
			close(late.pass)
			return first, retry
		})
	})
	t.Run("the first attempt was refused", func(t *testing.T) {
		w, _ := newWorld(t)
		w.fail = "uploads/b.txt"
		if code, _, _ := w.send("k", "a.txt", "new", "b.txt", "b"); code != 502 {
			t.Fatalf("status %d", code)
		}
		w.mu.Lock()
		w.fail = ""
		w.mu.Unlock()
		code, res, _ := w.send("k", "a.txt", "new", "b.txt", "b")
		if code != 202 || !slices.Equal(res.Files, names) || !maps.Equal(w.now(), want) {
			t.Fatalf("%d %v, files = %v", code, res.Files, w.now())
		}
	})
}
