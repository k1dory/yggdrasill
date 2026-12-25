package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"mime/multipart"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// uploadName is the name of an attachment in uploads/ ("": it has none that can be used).
func uploadName(fh *multipart.FileHeader) string {
	name := uploadNameRe.ReplaceAllString(path.Base(fh.Filename), "_")
	if name == "." || name == ".." {
		return ""
	}
	return name
}

// checkUploads refuses a message over a limit before any of its files is written.
func checkUploads(files []*multipart.FileHeader, limits orchestrator.FileLimits) error {
	if len(files) > limits.MaxUploadFiles {
		return fmt.Errorf("at most %d files per message", limits.MaxUploadFiles)
	}
	var total int64
	for _, fh := range files {
		if fh.Size > limits.MaxFile {
			return fmt.Errorf("attachment %s exceeds %d bytes", uploadName(fh), limits.MaxFile)
		}
		total += fh.Size
	}
	if total > limits.MaxUpload {
		return fmt.Errorf("the attachments exceed %d bytes together", limits.MaxUpload)
	}
	return nil
}

var errUploadName = errors.New("attachment without a usable name")

// uploads are the attachments of a message in the workspace.
type uploads struct {
	paths []string
	made  map[string]string // the version of each as it was written
}

// writeUploads writes the attachments of a message, each to a file that was not there: a name that is
// taken gets a number, a.txt, a-2.txt. When one fails, those before it are deleted again.
//
// Under an Idempotency-Key the paths are recorded before the message is said. An attempt that finds
// them uses them again, so message, answer and files tell the same names however often it is tried.
func (p *Platform) writeUploads(r *http.Request, sb *model.Sandbox, files []*multipart.FileHeader) (_ *uploads, err error) {
	up := &uploads{made: map[string]string{}}
	if len(files) == 0 {
		return up, nil
	}
	for _, fh := range files {
		if uploadName(fh) == "" {
			return nil, fmt.Errorf("%w: %q", errUploadName, fh.Filename)
		}
	}
	before, said, err := p.Orch.KeyedFiles(r.Context(), sb.ID)
	if err != nil {
		return nil, err
	}
	if said { // the message is not said again: only its answer is
		if up.paths = before; len(before) == 0 { // by an earlier release
			for _, fh := range files {
				up.paths = append(up.paths, numbered(uploadName(fh), 1))
			}
		}
		return up, nil
	}
	taken, err := p.uploadsThere(r, sb)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			p.removeUploads(r, sb, up)
		}
	}()
	for i, fh := range files {
		var res *model.FSResult
		if len(before) == len(files) {
			// The same content being there is a success.
			if res, err = p.writeUpload(r, sb, before[i], fh); err != nil {
				return nil, err
			}
		}
		for n := 1; res == nil || !res.OK; n++ {
			target := numbered(uploadName(fh), n)
			if taken[target] {
				continue
			}
			taken[target] = true
			if res, err = p.writeUpload(r, sb, target, fh); err != nil {
				return nil, err
			}
			if !res.OK && res.Code != model.FSMismatch { // that one: somebody was faster
				return nil, fmt.Errorf("%w: %s", orchestrator.ErrRuntime, res.Error)
			}
		}
		taken[res.Request] = true
		up.paths = append(up.paths, res.Request)
		if res.Version != nil {
			up.made[res.Request] = *res.Version
		}
	}
	if err = p.Orch.NoteKeyedFiles(r.Context(), up.paths); errors.Is(err, store.ErrAlreadySaid) {
		err = nil // a later attempt was faster: settleUploads
	}
	return up, err
}

// settleUploads, once the message is said, makes up what it names. Of two attempts under one
// Idempotency-Key that wrote their files at the same time (a slow one, and the retry that took the key
// over) one said the message: the other's files are deleted again, and its answer names the first one's.
func (p *Platform) settleUploads(r *http.Request, sb *model.Sandbox, up *uploads) error {
	if len(up.paths) == 0 {
		return nil
	}
	named, _, err := p.Orch.KeyedFiles(r.Context(), sb.ID)
	if err != nil || len(named) == 0 || slices.Equal(named, up.paths) {
		return err
	}
	extra := &uploads{made: maps.Clone(up.made)}
	for _, file := range named {
		delete(extra.made, file)
	}
	p.removeUploads(r, sb, extra)
	up.paths = named
	return nil
}

// numbered is the path of the n-th attachment with this name: a.txt, a-2.txt, a-3.txt.
func numbered(name string, n int) string {
	if n > 1 {
		ext := path.Ext(name)
		if ext == name { // .env
			ext = ""
		}
		name = fmt.Sprintf("%s-%d%s", strings.TrimSuffix(name, ext), n, ext)
	}
	return model.UploadsDir + name
}

// uploadsThere are the paths in uploads/ that are taken.
func (p *Platform) uploadsThere(r *http.Request, sb *model.Sandbox) (map[string]bool, error) {
	q := &query{r: r}
	wake := q.boolean("wake", true)
	if q.err != nil {
		return nil, fmt.Errorf("%w: %w", orchestrator.ErrBadRequest, q.err)
	}
	res, err := p.Orch.FS(r.Context(), sb.ID, model.FSRequest{Op: model.FSList, Path: model.UploadsDir, Depth: 1}, wake, fsTimeout(sb))
	if err != nil {
		return nil, err
	}
	taken := map[string]bool{}
	if !res.OK && res.Code != model.FSNotFound && fsStatus(res.Error) != http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", orchestrator.ErrRuntime, res.Error)
	}
	for _, e := range res.Entries {
		taken[e.Path] = true
	}
	return taken, nil
}

// writeUpload writes one attachment as a new file, for the agent's user alone.
func (p *Platform) writeUpload(r *http.Request, sb *model.Sandbox, target string, fh *multipart.FileHeader) (*model.FSResult, error) {
	done, err := p.Orch.Transfer(r.Context(), sb.Tenant, fh.Size)
	if err != nil {
		return nil, err
	}
	defer done()
	f, err := fh.Open()
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var data bytes.Buffer
	data.Grow(int(fh.Size) + bytes.MinRead)
	if n, err := data.ReadFrom(f); err != nil || n != fh.Size {
		return nil, errors.Join(errors.New("reading an attachment"), err)
	}
	req := model.FSRequest{Path: target, Mode: uploadMode, IfVersion: new("")}
	res, err := p.writeWorkspaceFile(r, sb.ID, req, data.Bytes(), done)
	if errors.Is(err, orchestrator.ErrFilesOutdated) && fh.Size <= plainWriteBytes {
		// A runner of an older release knows no condition: the name was free a moment ago.
		if done, err = p.Orch.Transfer(r.Context(), sb.Tenant, fh.Size); err != nil {
			return nil, err
		}
		defer done()
		req.IfVersion = nil
		res, err = p.writeWorkspaceFile(r, sb.ID, req, data.Bytes(), done)
	}
	return res, err
}

const uploadMode = "0600"

// notSaid: the refusal of a message that was certainly not delivered. After any other error it may
// have been, and the agent may be looking for its files.
func notSaid(err error) bool {
	for _, e := range []error{orchestrator.ErrBadRequest, orchestrator.ErrForbidden, orchestrator.ErrQuota, orchestrator.ErrQueueFull, orchestrator.ErrConflict, store.ErrNotFound} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// removeUploads deletes the attachments of a message that was refused, unless they changed since.
func (p *Platform) removeUploads(r *http.Request, sb *model.Sandbox, up *uploads) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for file, version := range up.made {
		wg.Go(func() {
			res, err := p.Orch.FS(ctx, sb.ID, model.FSRequest{Op: model.FSDelete, Path: file, IfVersion: &version}, false, 10*time.Second)
			if err == nil && !res.OK && res.Code != model.FSNotFound && res.Code != model.FSMismatch {
				err = errors.New(res.Error)
			}
			if err != nil && p.Log != nil {
				p.Log.WarnContext(ctx, "an attachment of a refused message stays in the workspace", "component", "http", "kind", "remove_upload", "sandbox_id", sb.ID, "err", err)
			}
		})
	}
	wg.Wait()
}
