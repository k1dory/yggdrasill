package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

// Workspace files, performed by the pod's runner (Orchestrator.FS). A file has a version, an opaque
// string that is another one after every change: writes, deletions and renames can be made to depend
// on it, so nobody's work is overwritten unseen.

// newFileMode is what a file written into the workspace gets when nobody says otherwise.
const newFileMode = "0644"

var fileMode = regexp.MustCompile(`^0?[0-7]{3}$`)

// plainWriteBytes is what a runner of any release writes whole. More goes as FSPut.
const plainWriteBytes = 16 << 20

// recursiveTimeout: a directory with many files takes a while to delete.
const recursiveTimeout = 3 * time.Minute

// fsTimeout is how long a file operation waits for the pod (longer when it has to wake).
func fsTimeout(sb *model.Sandbox) time.Duration {
	if sb.Status == model.StatusRunning {
		return 60 * time.Second
	}
	return 3 * time.Minute
}

// receiveContent reads a body into memory reserved for it. done gives the memory back; the content
// must not be used after that.
func receiveContent(o *orchestrator.Orchestrator, w http.ResponseWriter, r *http.Request, tenant string) (data []byte, done func(), err error) {
	limit := o.Cfg.Files.MaxFile
	if r.ContentLength > limit {
		w.Header().Set("Connection", "close") // the rest is not read first
		return nil, nil, &http.MaxBytesError{Limit: limit}
	}
	size := limit
	if r.ContentLength >= 0 {
		size = r.ContentLength
	}
	if done, err = o.Transfer(r.Context(), tenant, size); err != nil {
		return nil, nil, err
	}
	// A client that sends slowly, or stops, holds the memory no longer than this.
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(o.Cfg.Files.Transfer))
	defer rc.SetReadDeadline(time.Time{}) //nolint:errcheck
	var buf bytes.Buffer
	if r.ContentLength >= 0 {
		buf.Grow(int(size) + bytes.MinRead) // not grown on the way, which takes twice as much
	}
	if _, err = buf.ReadFrom(maxBytes(w, r.Body, limit)); err != nil {
		done()
		return nil, nil, err
	}
	return buf.Bytes(), done, nil
}

// readBlob reads a blob into memory reserved for it. done gives the memory back.
func readBlob(ctx context.Context, o *orchestrator.Orchestrator, tenant, name string) (data []byte, done func(), err error) {
	size, err := o.Store.BlobSize(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	if done, err = o.Transfer(ctx, tenant, size); err != nil {
		return nil, nil, err
	}
	if data, err = o.Store.GetBlob(ctx, name); err != nil {
		done()
		return nil, nil, err
	}
	return data, done, nil
}

// sendBlob writes a blob as the response, in memory reserved for it. Before the first byte head sets
// the headers; an error comes before that too.
func sendBlob(o *orchestrator.Orchestrator, w http.ResponseWriter, r *http.Request, tenant, name string, head func(data []byte)) error {
	data, done, err := readBlob(r.Context(), o, tenant, name)
	if err != nil {
		return err
	}
	defer done()
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(o.Cfg.Files.Transfer))
	defer rc.SetWriteDeadline(time.Time{}) //nolint:errcheck
	head(data)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = w.Write(data)
	return nil
}

func writeReceiveErr(w http.ResponseWriter, err error) {
	var mbe *http.MaxBytesError
	switch {
	case errors.As(err, &mbe):
		writeErr(w, http.StatusRequestEntityTooLarge, fmt.Errorf("file exceeds %d bytes", mbe.Limit))
	case errors.Is(err, os.ErrDeadlineExceeded):
		writeErrWith(w, http.StatusRequestTimeout, ErrorBody{Code: CodeTimeout}, errors.New("the content did not arrive in time"))
	case errors.Is(err, orchestrator.ErrBusy):
		writeOrchErr(w, err)
	default:
		writeErr(w, http.StatusBadRequest, err)
	}
}

// writeBusy is 503 with Retry-After: the memory for contents is taken.
func writeBusy(w http.ResponseWriter, err error) {
	w.Header().Set("Retry-After", "5")
	writeErr(w, http.StatusServiceUnavailable, err)
}

// writeFSErr answers with the refusal of the pod's runner.
func writeFSErr(w http.ResponseWriter, res *model.FSResult) {
	err := errors.New(res.Error)
	switch res.Code {
	case model.FSNotFound:
		writeErr(w, http.StatusNotFound, err)
	case model.FSInvalid:
		writeErr(w, http.StatusBadRequest, err)
	case model.FSTooLarge:
		writeErr(w, http.StatusRequestEntityTooLarge, err)
	case model.FSMismatch:
		writeErrWith(w, http.StatusPreconditionFailed, ErrorBody{Code: CodeVersionMismatch, Version: res.Version}, err)
	case model.FSNotEmpty:
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: CodeNotEmpty}, err)
	case model.FSTargetExists:
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: CodeTargetExists}, err)
	default:
		writeErr(w, fsStatus(res.Error), err)
	}
}

// fsStatus maps the error text of a runner without codes: a missing path is 404, the rest 502.
func fsStatus(msg string) int {
	switch {
	case strings.Contains(msg, "no such file"), strings.Contains(msg, "not found"):
		return http.StatusNotFound
	case strings.Contains(msg, "too large"), strings.Contains(msg, "exceeds"):
		return http.StatusRequestEntityTooLarge
	case strings.Contains(msg, "is a directory"), strings.Contains(msg, "not a directory"):
		return http.StatusBadRequest
	}
	return http.StatusBadGateway
}

// condition is the version a request depends on: If-Match with a version, or If-None-Match: * for
// "only when there is no such file" (""). nil: it depends on none.
func condition(r *http.Request) (*string, error) {
	match, none := r.Header.Values("If-Match"), r.Header.Values("If-None-Match")
	switch {
	case len(match)+len(none) == 0:
		return nil, nil
	case len(match)+len(none) > 1:
		return nil, errors.New("one of If-Match and If-None-Match, once")
	case len(none) == 1:
		if strings.TrimSpace(none[0]) != "*" {
			return nil, errors.New("If-None-Match: only * is supported")
		}
		return new(""), nil
	}
	v := strings.TrimSpace(match[0])
	if len(v) < 3 || v[0] != '"' || v[len(v)-1] != '"' || strings.ContainsAny(v[1:len(v)-1], `",`) {
		return nil, errors.New(`If-Match: one version in double quotes, as ETag has it`)
	}
	return new(v[1 : len(v)-1]), nil
}

func (p *Platform) listFiles(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	q := &query{r: r}
	depth, wake := int(q.int64("depth", 1)), q.boolean("wake", true)
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	if depth < 1 || depth > 8 {
		writeErr(w, http.StatusBadRequest, errors.New("depth must be 1..8"))
		return
	}
	res, err := p.Orch.FS(r.Context(), sb.ID, model.FSRequest{Op: model.FSList, Path: r.URL.Query().Get("path"), Depth: depth}, wake, fsTimeout(sb))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if !res.OK {
		writeFSErr(w, res)
		return
	}
	if res.Entries == nil {
		res.Entries = []model.FSEntry{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": res.Entries, "truncated": res.Truncated})
}

func (p *Platform) readFile(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	q := &query{r: r}
	wake := q.boolean("wake", true)
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	res, err := p.Orch.FS(r.Context(), sb.ID, model.FSRequest{Op: model.FSRead, Path: r.URL.Query().Get("path")}, wake, fsTimeout(sb))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if !res.OK {
		writeFSErr(w, res)
		return
	}
	defer p.Orch.Store.DeleteBlob(context.WithoutCancel(r.Context()), res.Blob) //nolint:errcheck
	err = sendBlob(p.Orch, w, r, sb.Tenant, res.Blob, func(data []byte) {
		ct := res.ContentType
		if ct == "" {
			ct = http.DetectContentType(data)
		}
		w.Header().Set("Content-Type", ct)
		w.Header().Set("X-File-Size", strconv.FormatInt(res.Size, 10))
		if res.Mode != "" {
			w.Header().Set("X-File-Mode", res.Mode)
		}
		if res.Version != nil && *res.Version != "" {
			w.Header().Set("ETag", `"`+*res.Version+`"`)
		}
	})
	if errors.Is(err, orchestrator.ErrBusy) {
		writeOrchErr(w, err)
	} else if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("file content was not delivered: %w", err))
	}
}

func (p *Platform) writeFile(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	mode := r.URL.Query().Get("mode")
	if mode == "" {
		mode = newFileMode
	}
	if !fileMode.MatchString(mode) {
		writeErr(w, http.StatusBadRequest, errors.New("mode must be octal permissions, 0000 to 0777"))
		return
	}
	version, err := condition(r)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	data, done, err := receiveContent(p.Orch, w, r, sb.Tenant)
	if err != nil {
		writeReceiveErr(w, err)
		return
	}
	res, err := p.writeWorkspaceFile(r, sb.ID, model.FSRequest{Path: r.URL.Query().Get("path"), Mode: mode, IfVersion: version}, data, done)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if !res.OK {
		writeFSErr(w, res)
		return
	}
	// A runner of an older release tells neither mode nor version, and writes 0644 whatever was there.
	writeJSON(w, http.StatusOK, struct {
		Path    string  `json:"path"`
		Size    int64   `json:"size"`
		Mode    string  `json:"mode,omitempty"`
		Version *string `json:"version,omitempty"`
	}{res.Request, res.Size, res.Mode, res.Version})
}

// writeWorkspaceFile stores data as a blob, gives its memory back (done), and asks the pod to write
// it as req says. A mode always goes along: it also asks the runner for the file's permissions in its
// answer. Request of the result is the path written.
func (p *Platform) writeWorkspaceFile(r *http.Request, sandboxID string, req model.FSRequest, data []byte, done func()) (*model.FSResult, error) {
	defer done()
	cp, err := orchestrator.CleanFSPath(req.Path)
	if err != nil || cp == "." {
		return nil, fmt.Errorf("%w: path is required", orchestrator.ErrBadRequest)
	}
	q := &query{r: r}
	wake := q.boolean("wake", true)
	if q.err != nil {
		return nil, fmt.Errorf("%w: %w", orchestrator.ErrBadRequest, q.err)
	}
	sb, err := p.Orch.Get(r.Context(), sandboxID)
	if err != nil {
		return nil, err
	}
	req.Op, req.Path, req.Blob = model.FSWrite, cp, orchestrator.FSBlobName(sandboxID)
	if req.IfVersion != nil || len(data) > plainWriteBytes {
		req.Op = model.FSPut
	}
	if err := p.Orch.Store.PutBlob(r.Context(), req.Blob, data); err != nil {
		return nil, err
	}
	defer p.Orch.Store.DeleteBlob(context.WithoutCancel(r.Context()), req.Blob) //nolint:errcheck
	done()                                                                      // the pod fetches it in memory of its own
	res, err := p.Orch.FS(r.Context(), sandboxID, req, wake, fsTimeout(sb))
	if err != nil {
		return nil, err
	}
	if res.OK {
		res.Request = cp
	}
	return res, nil
}

func (p *Platform) deleteFile(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	q := &query{r: r}
	req := model.FSRequest{Op: model.FSDelete, Path: q.str("path"), Recursive: q.boolean("recursive", false)}
	wake := q.boolean("wake", true)
	version, err := condition(r)
	if err = errors.Join(q.err, err); err == nil && version != nil && *version == "" {
		err = errors.New("If-None-Match has no meaning here")
	}
	if err == nil && strings.Trim(req.Path, "/ ") == "" {
		err = errors.New("path is required")
	}
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	req.IfVersion = version
	timeout := fsTimeout(sb)
	if req.Recursive {
		timeout = max(timeout, recursiveTimeout)
	}
	res, err := p.Orch.FS(r.Context(), sb.ID, req, wake, timeout)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if !res.OK {
		writeFSErr(w, res)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (p *Platform) moveFile(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	var body struct {
		From    string `json:"from"`
		To      string `json:"to"`
		Version string `json:"version"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeBodyErr(w, err)
		return
	}
	q := &query{r: r}
	wake := q.boolean("wake", true)
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	if strings.Trim(body.From, "/ ") == "" || strings.Trim(body.To, "/ ") == "" {
		writeErr(w, http.StatusBadRequest, errors.New("from and to are required"))
		return
	}
	req := model.FSRequest{Op: model.FSMove, Path: body.From, To: body.To}
	if body.Version != "" {
		req.IfVersion = &body.Version
	}
	res, err := p.Orch.FS(r.Context(), sb.ID, req, wake, fsTimeout(sb))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if !res.OK {
		writeFSErr(w, res)
		return
	}
	to, _ := orchestrator.CleanFSPath(body.To)
	out := map[string]any{"path": to}
	if res.Version != nil && *res.Version != "" {
		out["version"] = *res.Version
	}
	writeJSON(w, http.StatusOK, out)
}
