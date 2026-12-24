package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

// filesPod is a sandbox whose runner answers file requests with answer, told what it was asked.
func filesPod(t *testing.T, answer func(model.FSRequest) model.FSResult) (p *round2Pod, asked chan model.FSRequest) {
	t.Helper()
	p, asked = newRound2Pod(t), make(chan model.FSRequest, 100)
	stop := make(chan struct{})
	stopped := make(chan struct{})
	t.Cleanup(func() { close(stop); <-stopped })
	go func() {
		defer close(stopped)
		var after int64
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, raw := call(t, "GET", p.s.gateway.URL+"/agent/fs/requests?wait=0s&after="+jsonInt(after), "", nil, p.cert)
			var evs []model.Event
			_ = json.Unmarshal(raw, &evs)
			for _, e := range evs {
				after = e.ID
				var req model.FSRequest
				_ = json.Unmarshal([]byte(e.Data), &req)
				res := answer(req)
				asked <- req
				if res.Request = req.ID; res.Error == "silent" {
					continue
				}
				if resp, body := call(t, "POST", p.s.gateway.URL+"/agent/fs/results", "", res, p.cert); resp.StatusCode != 204 {
					t.Errorf("answer: %d %s", resp.StatusCode, body)
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return p, asked
}

func (p *round2Pod) files(path string) string {
	return p.s.platform.URL + "/v1/sandboxes/" + p.sb.ID + "/files" + path
}

func TestFileConditionsAndRefusals(t *testing.T) {
	var next model.FSResult
	p, asked := filesPod(t, func(model.FSRequest) model.FSResult { return next })
	no := func(code string, version *string) model.FSResult {
		return model.FSResult{Error: "a: refused", Code: code, Version: version}
	}
	yes := model.FSResult{OK: true, Mode: "0644", Version: new("v2")}
	for _, tc := range []struct {
		what, method, path string
		body               any
		headers            []string
		answer             model.FSResult
		op                 string // what the runner is asked; "": nothing
		version            string // the condition it gets, "-": none
		status             int
		want               string
	}{
		{"plain write", "PUT", "/content?path=a", "x", nil, yes, model.FSWrite, "-", 200, `"version":"v2"`},
		{"over a version", "PUT", "/content?path=a", "x", []string{"If-Match", `"v1"`}, yes, model.FSPut, "v1", 200, `"version":"v2"`},
		{"only create", "PUT", "/content?path=a", "x", []string{"If-None-Match", "*"}, yes, model.FSPut, "", 200, `"version":"v2"`},
		{"another version", "PUT", "/content?path=a", "x", []string{"If-Match", `"v1"`}, no(model.FSMismatch, new("v3")), model.FSPut, "v1", 412, `"version":"v3"`},
		{"the file is gone", "PUT", "/content?path=a", "x", []string{"If-Match", `"v1"`}, no(model.FSMismatch, new("")), model.FSPut, "v1", 412, `"version":""`},
		{"an older runner", "PUT", "/content?path=a", "x", []string{"If-Match", `"v1"`}, model.FSResult{Error: "unknown operation put"}, model.FSPut, "v1", 409, CodeRunnerOutdated},
		{"no quotes", "PUT", "/content?path=a", "x", []string{"If-Match", "v1"}, yes, "", "", 400, CodeBadRequest},
		{"any version", "PUT", "/content?path=a", "x", []string{"If-Match", "*"}, yes, "", "", 400, CodeBadRequest},
		{"not that version", "PUT", "/content?path=a", "x", []string{"If-None-Match", `"v1"`}, yes, "", "", 400, CodeBadRequest},
		{"both", "PUT", "/content?path=a", "x", []string{"If-None-Match", "*", "If-Match", `"v1"`}, yes, "", "", 400, CodeBadRequest},
		{"over 16 MiB", "PUT", "/content?path=a", strings.Repeat("x", plainWriteBytes+1), nil, yes, model.FSPut, "-", 200, ""},
		{"over 25 MiB", "PUT", "/content?path=a", strings.Repeat("x", orchestrator.MaxFileBytes+1), nil, yes, "", "", 413, CodeTooLarge},

		{"delete", "DELETE", "?path=a", nil, []string{"If-Match", `"v1"`}, model.FSResult{OK: true}, model.FSDelete, "v1", 204, ""},
		{"delete nothing", "DELETE", "?path=a", nil, nil, no(model.FSNotFound, nil), model.FSDelete, "-", 404, CodeNotFound},
		{"delete a full directory", "DELETE", "?path=a", nil, nil, no(model.FSNotEmpty, nil), model.FSDelete, "-", 409, CodeNotEmpty},
		{"delete, older runner", "DELETE", "?path=a", nil, nil, model.FSResult{Error: "unknown operation delete"}, model.FSDelete, "-", 409, CodeRunnerOutdated},
		{"delete everything", "DELETE", "?path=/&recursive=true", nil, nil, yes, "", "", 400, CodeBadRequest},
		{"delete with ..", "DELETE", "?path=a/../../b", nil, nil, yes, "", "", 400, CodeBadRequest},

		{"move", "POST", "/move", map[string]string{"from": "a", "to": "/workspace/b", "version": "v1"}, nil, yes, model.FSMove, "v1", 200, `{"path":"b","version":"v2"}`},
		{"move a directory", "POST", "/move", map[string]string{"from": "a", "to": "b"}, nil, model.FSResult{OK: true, Version: new("")}, model.FSMove, "-", 200, `{"path":"b"}`},
		{"move onto something", "POST", "/move", map[string]string{"from": "a", "to": "b"}, nil, no(model.FSTargetExists, nil), model.FSMove, "-", 409, CodeTargetExists},
		{"move out", "POST", "/move", map[string]string{"from": "a", "to": "../b"}, nil, yes, "", "", 400, CodeBadRequest},
		{"move to nowhere", "POST", "/move", map[string]string{"from": "a"}, nil, yes, "", "", 400, CodeBadRequest},
	} {
		next = tc.answer
		h := map[string]string{}
		for i := 0; i < len(tc.headers); i += 2 {
			h[tc.headers[i]] = tc.headers[i+1]
		}
		resp, body := call(t, tc.method, p.files(tc.path), "t0k", tc.body, h)
		if resp.StatusCode != tc.status || !strings.Contains(string(body), tc.want) {
			t.Errorf("%s: %d %s, want %d %s", tc.what, resp.StatusCode, body, tc.status, tc.want)
		}
		select {
		case req := <-asked:
			version := "-"
			if req.IfVersion != nil {
				version = *req.IfVersion
			}
			if req.Op != tc.op || version != tc.version || req.MaxBytes != orchestrator.MaxFileBytes {
				t.Errorf("%s: the runner is asked %+v (version %q)", tc.what, req, version)
			}
		default:
			if tc.op != "" {
				t.Errorf("%s: the runner is not asked", tc.what)
			}
		}
	}
}

func TestReadingTellsTheVersion(t *testing.T) {
	var p *round2Pod
	p, _ = filesPod(t, func(req model.FSRequest) model.FSResult {
		if req.Op == model.FSList {
			return model.FSResult{OK: true, Entries: []model.FSEntry{{Path: "a", Type: "file", Mode: "0755", Version: "v1"}}}
		}
		_, b := call(t, "POST", p.s.gateway.URL+"/agent/blobs", "", "content", p.cert)
		var out struct{ Name string }
		_ = json.Unmarshal(b, &out)
		return model.FSResult{OK: true, Blob: out.Name, Size: 7, Mode: "0755", Version: new("v1")}
	})
	resp, body := call(t, "GET", p.files("/content?path=a"), "t0k", nil, nil)
	if resp.StatusCode != 200 || string(body) != "content" || resp.Header.Get("ETag") != `"v1"` || resp.Header.Get("X-File-Mode") != "0755" {
		t.Errorf("read: %d %s %v", resp.StatusCode, body, resp.Header)
	}
	if _, body := call(t, "GET", p.files(""), "t0k", nil, nil); !strings.Contains(string(body), `"mode":"0755","version":"v1"`) {
		t.Errorf("list: %s", body)
	}
}

// A deletion the runner took and never answered is a 504 that says so, and the runner of the next
// pod is not asked: it would find nothing and say 404, or delete what came there since.
func TestALostDeletionIsNotDoneByTheNextPod(t *testing.T) {
	p := newRound2Pod(t)
	ctx := t.Context()
	errs := make(chan error, 1)
	go func() {
		_, err := p.s.orch.FS(ctx, p.sb.ID, model.FSRequest{Op: model.FSDelete, Path: "a"}, true, 6*time.Second)
		errs <- err
	}()
	sb, err := p.s.orch.Get(ctx, p.sb.ID)
	if err != nil || sb.Instance == 0 {
		t.Fatalf("%+v %v", sb, err)
	}
	pending := func(instance int) int {
		evs, err := p.s.orch.PendingFSOf(ctx, p.sb.ID, instance, 0)
		if err != nil {
			t.Fatal(err)
		}
		return len(evs)
	}
	for end := time.Now().Add(5 * time.Second); pending(sb.Instance) == 0 && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
	}
	if mine, next := pending(sb.Instance), pending(sb.Instance+1); mine != 1 || next != 0 {
		t.Errorf("asked of its runner %d times, of the next one %d", mine, next)
	}
	if err := <-errs; !errors.Is(err, orchestrator.ErrTimeout) || !strings.Contains(err.Error(), "may have been done") {
		t.Errorf("the client gets %v", err)
	}
	if n := pending(sb.Instance); n != 0 {
		t.Error("the client is gone and the runner is still asked")
	}
}

// One tenant's transfers take half of the memory at most: it gets 503 and the others go on. A client
// that stops sending gives its share back.
func TestTransfersShareTheMemory(t *testing.T) {
	s := newStack(t)
	limits := orchestrator.FileLimits{MaxFile: 1 << 20, MaxUpload: 2 << 20, Memory: 4 << 20, Wait: 100 * time.Millisecond, Transfer: 4 * time.Second}
	if err := limits.Validate(); err != nil {
		t.Fatal(err)
	}
	*s.orch = *orchestrator.New(s.orch.Store, s.rt, s.orch.Retirer, s.orch.Hub, func() orchestrator.Config { c := s.orch.Cfg; c.Files = limits; return c }(), nil) //nolint:govet
	ids := map[string]string{}
	for _, who := range []string{"alice", "bob"} {
		resp, body := call(t, "POST", s.platform.URL+"/v1/sandboxes", "t0k", map[string]any{"name": who, "slug": "backend-dev", "owner": who, "tenant": who}, nil)
		var sb model.Sandbox
		if _ = json.Unmarshal(body, &sb); resp.StatusCode != 201 {
			t.Fatalf("%d %s", resp.StatusCode, body)
		}
		ids[who] = sb.ID
	}
	target := func(who string) string { return "/v1/sandboxes/" + ids[who] + "/files/content?path=a" }

	// alice announces a megabyte and sends a byte.
	conn, err := net.Dial("tcp", strings.TrimPrefix(s.platform.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, "PUT "+target("alice")+" HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer t0k\r\nContent-Length: 1048576\r\n\r\nx")
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		done, err := s.orch.Transfer(t.Context(), "alice", 1<<20)
		if err != nil {
			break // it is being received
		}
		done()
	}
	resp, body := call(t, "PUT", s.platform.URL+target("alice"), "t0k", "small", nil)
	if resp.StatusCode != 503 || resp.Header.Get("Retry-After") == "" || !strings.Contains(string(body), CodeUnavailable) {
		t.Errorf("alice's next one: %d %v %s", resp.StatusCode, resp.Header, body)
	}
	done, err := s.orch.Transfer(t.Context(), "bob", 1<<20)
	if err != nil {
		t.Errorf("bob has to wait for alice: %v", err)
	} else {
		done()
	}
	_ = conn.SetReadDeadline(time.Now().Add(20 * time.Second))
	answer := make([]byte, 4096)
	n, _ := conn.Read(answer)
	if !bytes.Contains(answer[:n], []byte("408")) || !bytes.Contains(answer[:n], []byte(CodeTimeout)) {
		t.Errorf("the slow one gets %q", answer[:n])
	}
	if done, err := s.orch.Transfer(t.Context(), "alice", 1<<20); err != nil {
		t.Errorf("the slow one's share is not given back: %v", err)
	} else {
		done()
	}
}

func TestAttachmentsAreLimitedTogether(t *testing.T) {
	s := newStack(t)
	s.orch.Cfg.Files.MaxUpload = 3 << 20
	sb, hdr := agentOf(t, s, "many")
	files := map[string]string{}
	go fakeRunner(t.Context(), t, s.gateway.URL, hdr, files)
	mib := strings.Repeat("x", 1<<20)
	ct, b := multipartBody(t, "", "four", [2]string{"1", mib}, [2]string{"2", mib}, [2]string{"3", mib}, [2]string{"4", mib[:1<<19]})
	resp, body := postRaw(t, s.platform.URL+"/v1/sandboxes/"+sb.ID+"/messages", "alice-tok", ct, bytes.NewReader(b), nil)
	wantErr(t, "over the limit together", resp, body, http.StatusRequestEntityTooLarge, CodeTooLarge)
	if len(files) != 0 {
		t.Errorf("written before that was known: %d", len(files))
	}
}

func TestFileLimits(t *testing.T) {
	for _, tc := range []struct {
		l  orchestrator.FileLimits
		ok bool
	}{
		{orchestrator.FileLimits{}, true},
		{orchestrator.FileLimits{MaxFile: 100 << 20}, true}, // the other two grow with it
		{orchestrator.FileLimits{MaxFile: 100 << 20, Memory: 256 << 20}, false},
		{orchestrator.FileLimits{MaxFile: 100 << 20, MaxUpload: 50 << 20}, false},
		{orchestrator.FileLimits{MaxUploadFiles: -1}, false},
	} {
		if err := tc.l.Validate(); (err == nil) != tc.ok {
			t.Errorf("%+v: %v", tc.l, err)
		}
	}
}

// A file moved to the name of an attachment that is to be erased with its conversation is another
// file, like one written there.
func TestAFileMovedToADeletedNameStays(t *testing.T) {
	for _, ok := range []bool{false, true} {
		p, _ := filesPod(t, func(model.FSRequest) model.FSResult {
			if ok {
				return model.FSResult{OK: true}
			}
			return model.FSResult{Error: "a: refused", Code: model.FSNotFound}
		})
		if err := p.base.EraseFile(t.Context(), p.sb.ID, "uploads/a.txt"); err != nil {
			t.Fatal(err)
		}
		call(t, "POST", p.files("/move"), "t0k", map[string]string{"from": "b", "to": "uploads/a.txt"}, nil)
		if left, err := p.base.HasAgentErasures(t.Context(), p.sb.ID); err != nil || left == ok {
			t.Errorf("moved %v, still to be erased %v %v", ok, left, err)
		}
	}
}
