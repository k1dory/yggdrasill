package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"path"
	"regexp"
	"slices"
	"strconv"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
)

// The repository in a sandbox's workspace, looked at and brought up to date by the pod's runner. The
// runner uses nothing of the repository's configuration that names a command, so there is no commit,
// push or arbitrary git here: those are the agent's.

// gitPullTimeout: the fetch alone may take two minutes.
const gitPullTimeout = 4 * time.Minute

var gitRev = regexp.MustCompile(`^[0-9a-f]{7,64}$`)

// gitConflicts are the refusals of the runner that are 409 with their own code.
var gitConflicts = []string{model.GitUnsupported, model.GitLocalChanges, model.GitDiverged, model.GitOtherBranch, model.GitNoCommit,
	model.GitNoUpstream, model.GitBusy, model.GitRunActive, model.GitFilters}

func (p *Platform) gitRoutes(mux *routeMux) {
	mux.HandleFunc("GET /v1/sandboxes/{id}/git/status", p.auth(p.repoStatus))
	mux.HandleFunc("GET /v1/sandboxes/{id}/git/commits", p.auth(p.repoCommits))
	mux.HandleFunc("GET /v1/sandboxes/{id}/git/history", p.auth(p.repoHistory))
	mux.HandleFunc("GET /v1/sandboxes/{id}/git/content", p.auth(p.repoContent))
	mux.HandleFunc("GET /v1/sandboxes/{id}/git/diff", p.auth(p.repoDiff))
	mux.HandleFunc("POST /v1/sandboxes/{id}/git/pull", p.auth(p.repoPull))
}

func (p *Platform) repoStatus(w http.ResponseWriter, r *http.Request) {
	gitRead[model.GitStatus](p, w, r, model.GitDoStatus, func(q *query, req *model.GitRequest) {})
}

func (p *Platform) repoCommits(w http.ResponseWriter, r *http.Request) {
	gitRead[model.GitCommits](p, w, r, model.GitDoCommits, func(q *query, req *model.GitRequest) {
		req.Limit = q.limit(model.GitDefaultLog, model.GitMaxLog)
	})
}

func (p *Platform) repoHistory(w http.ResponseWriter, r *http.Request) {
	gitRead[model.GitHistory](p, w, r, model.GitDoHistory, func(q *query, req *model.GitRequest) {
		req.Limit = q.limit(model.GitDefaultLogOf1, model.GitMaxLog)
		q.file()
	})
}

func (p *Platform) repoDiff(w http.ResponseWriter, r *http.Request) {
	gitRead[model.GitDiff](p, w, r, model.GitDoDiff, func(q *query, req *model.GitRequest) {
		if req.Rev = q.str("rev"); req.Rev != "" {
			q.rev("rev", req.Rev)
		}
	})
}

// file requires a path.
func (q *query) file() {
	if p, err := orchestrator.CleanFSPath(q.str("path")); err != nil || p == "." {
		q.fail("path", errors.New("a file is required"))
	}
}

func (q *query) rev(name, v string) {
	if !gitRev.MatchString(v) {
		q.fail(name, errors.New("must be 7 to 64 hexadecimal digits of a commit"))
	}
}

// gitRead answers with what the runner found out, a T.
func gitRead[T any](p *Platform, w http.ResponseWriter, r *http.Request, do string, more func(*query, *model.GitRequest)) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	q, req := &query{r: r}, &model.GitRequest{Do: do}
	wake := q.boolean("wake", true)
	if more(q, req); q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	gitJSON[T](p, w, r, sb, q.str("path"), req, wake, fsTimeout(sb))
}

func gitJSON[T any](p *Platform, w http.ResponseWriter, r *http.Request, sb *model.Sandbox, in string, req *model.GitRequest, wake bool, timeout time.Duration) {
	res, done := p.askGit(w, r, sb, in, req, wake, timeout)
	if res == nil {
		return
	}
	defer done()
	data, giveBack, err := readBlob(r.Context(), p.Orch, sb.Tenant, res.Blob)
	if errors.Is(err, orchestrator.ErrBusy) {
		writeOrchErr(w, err)
		return
	}
	var out T
	if err == nil {
		defer giveBack()
		err = json.Unmarshal(data, &out)
	}
	if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("the answer was not delivered: %w", err))
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// askGit has the runner do it. nil: the refusal is written. done deletes the answer's blob.
func (p *Platform) askGit(w http.ResponseWriter, r *http.Request, sb *model.Sandbox, in string, req *model.GitRequest, wake bool, timeout time.Duration) (res *model.FSResult, done func()) {
	res, err := p.Orch.FS(r.Context(), sb.ID, model.FSRequest{Op: model.FSGit, Path: in, Git: req}, wake, timeout)
	if err != nil {
		writeOrchErr(w, err)
		return nil, nil
	}
	if res.OK {
		return res, func() { _ = p.Orch.Store.DeleteBlob(context.WithoutCancel(r.Context()), res.Blob) }
	}
	switch err := errors.New(res.Error); {
	case slices.Contains(gitConflicts, res.Code):
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: res.Code}, err)
	case res.Code == model.GitNoRepository:
		writeErrWith(w, http.StatusNotFound, ErrorBody{Code: res.Code}, err)
	case res.Code == model.GitTooLong:
		writeErr(w, http.StatusGatewayTimeout, err)
	case res.Code == "", res.Code == model.GitFetchFailed:
		writeErr(w, http.StatusBadGateway, err) // the text is git's: nothing is read out of it
	default:
		writeFSErr(w, res)
	}
	return nil, nil
}

func (p *Platform) repoContent(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	q := &query{r: r}
	req, wake := &model.GitRequest{Do: model.GitDoContent, Rev: q.str("rev")}, q.boolean("wake", true)
	q.file()
	if q.rev("rev", req.Rev); q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	res, done := p.askGit(w, r, sb, q.str("path"), req, wake, fsTimeout(sb))
	if res == nil {
		return
	}
	defer done()
	err := sendBlob(p.Orch, w, r, sb.Tenant, res.Blob, func(data []byte) {
		w.Header().Set("Content-Type", http.DetectContentType(data))
		w.Header().Set("X-File-Size", strconv.Itoa(len(data)))
		w.Header().Set("Content-Disposition", mime.FormatMediaType("inline", map[string]string{"filename": path.Base(q.str("path"))}))
	})
	if errors.Is(err, orchestrator.ErrBusy) {
		writeOrchErr(w, err)
	} else if err != nil {
		writeErr(w, http.StatusBadGateway, fmt.Errorf("file content was not delivered: %w", err))
	}
}

func (p *Platform) repoPull(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	var body struct {
		Path   string `json:"path"`
		Branch string `json:"branch"`
		SHA    string `json:"sha"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeBodyErr(w, err)
		return
	}
	q := &query{r: r}
	wake := q.boolean("wake", true)
	if body.SHA != "" {
		q.rev("sha", body.SHA)
	}
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	gitJSON[model.GitPull](p, w, r, sb, body.Path, &model.GitRequest{Do: model.GitDoPull, Branch: body.Branch, Rev: body.SHA}, wake, max(gitPullTimeout, fsTimeout(sb)))
}
