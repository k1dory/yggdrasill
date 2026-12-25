package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"agent-sandbox/internal/model"
)

// Limits of the workspace file operations.
const (
	maxFileBytes   = 16 << 20 // for a control plane that names no limit
	maxListEntries = 5000
)

func workspaceRoot() string {
	if r := os.Getenv("SANDBOX_WORKSPACE"); r != "" {
		return r
	}
	return "/workspace"
}

// serveFiles long-polls for file operations the control plane asked for and answers them:
// listings and reads of the workspace, writes of uploaded content. It runs beside the run
// loop, so files are reachable while the agent works and while it waits. The cursor moves
// past a request only once its answer is acknowledged: an answer lost to a transient failure
// is retried, and a request still unanswered is delivered again by the next poll.
func serveFiles(ctx context.Context, c *client, root string) {
	var after int64
	// What was done and is not acknowledged: the request comes again and is not done twice.
	done := map[string]model.FSResult{}
	for ctx.Err() == nil {
		var evs []model.Event
		_, err := c.do(ctx, http.MethodGet, fmt.Sprintf("/agent/fs/requests?after=%d&wait=30s", after), nil, &evs)
		if err != nil {
			if !sleepCtx(ctx, 5*time.Second) {
				return
			}
			continue
		}
		for _, e := range evs {
			var req model.FSRequest
			if json.Unmarshal([]byte(e.Data), &req) != nil {
				after = e.ID
				continue
			}
			if req.Op == model.FSGit { // beside the others: a fetch takes its time
				after = e.ID
				go func() {
					if err := c.postResult(ctx, c.serveGit(ctx, root, req)); err != nil {
						fmt.Fprintln(os.Stderr, "agent-runner: git result not acknowledged:", err)
					}
				}()
				continue
			}
			res, again := done[req.ID]
			if !again {
				res = c.serveFile(ctx, root, req)
				done[req.ID] = res
			}
			if err := c.postResult(ctx, res); err != nil {
				fmt.Fprintln(os.Stderr, "agent-runner: file result not acknowledged, will retry:", err)
				break // the cursor stays: the next poll delivers this request again
			}
			delete(done, req.ID)
			after = e.ID
		}
	}
}

// postResult delivers an answer and insists on an acknowledgement: transient failures (5xx,
// network) are retried with backoff; a 4xx means the answer is not wanted.
func (c *client) postResult(ctx context.Context, res model.FSResult) error {
	body, _ := json.Marshal(res)
	var lastErr error
	for attempt := 0; attempt < 5 && ctx.Err() == nil; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(1<<attempt) * 250 * time.Millisecond):
			}
		}
		code, err := c.do(ctx, http.MethodPost, "/agent/fs/results", body, nil)
		if err == nil {
			return nil
		}
		if code >= 400 && code < 500 {
			return nil // refused for good: nothing to retry
		}
		lastErr = err
	}
	return lastErr
}

// serveFile performs one request inside the workspace. Every path is opened relative to the
// workspace root with os.Root, so neither ".." nor a symlink (of the file or any parent,
// existing or about to be created) can reach outside it.
func (c *client) serveFile(ctx context.Context, root string, req model.FSRequest) model.FSResult {
	res := model.FSResult{Request: req.ID}
	ws, err := os.OpenRoot(root)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer ws.Close()
	rel, err := relPath(req.Path)
	if err != nil {
		return failed(res, req, refuse(model.FSInvalid, "%s", err))
	}
	switch req.Op {
	case model.FSList:
		res.Entries, res.Truncated, err = listDir(ws, rel, req.Depth, req.Versions)
	case model.FSRead:
		res, err = c.sendFile(ctx, ws, rel, req)
	case model.FSWrite, model.FSPut:
		res, err = c.putFile(ctx, ws, rel, req)
		if req.Mode == "" { // a control plane that names none refuses an answer with one
			res.Mode = ""
		}
		if !req.Versions {
			res.Version = nil
		}
	case model.FSDelete:
		err = c.deletePath(ws, rel, req)
	case model.FSMove:
		res, err = c.movePath(ws, rel, req)
	case model.FSPorts:
		res.Ports, err = listeningPorts()
	default:
		err = errors.New(model.FSUnknownOp + req.Op)
	}
	res.Request = req.ID
	if err != nil {
		return failed(model.FSResult{Request: req.ID}, req, err)
	}
	res.OK = true
	return res
}

// relPath normalises a request path to a clean relative one ("." for the root). Escapes are
// refused here as well, though os.Root would refuse them too.
func relPath(p string) (string, error) {
	p = strings.TrimPrefix(strings.TrimSpace(p), "/workspace")
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return "", errors.New(p + ": path escapes the workspace")
		}
	}
	clean := path.Clean("/" + p)
	if clean == "/" {
		return ".", nil
	}
	return strings.TrimPrefix(clean, "/"), nil
}

// fsError turns os.Root's refusals and OS errors into the messages the API maps to statuses.
func fsError(err error) string {
	var pe *os.PathError
	if errors.As(err, &pe) && strings.Contains(pe.Err.Error(), "escapes from parent") {
		return pe.Path + ": path escapes the workspace"
	}
	return err.Error()
}

func listDir(ws *os.Root, rel string, depth int, versions bool) ([]model.FSEntry, bool, error) {
	if depth < 1 {
		depth = 1
	}
	st, err := ws.Stat(rel)
	if err != nil {
		return nil, false, err
	}
	if !st.IsDir() {
		return nil, false, refuse(model.FSInvalid, "%s: not a directory", rel)
	}
	var out []model.FSEntry
	truncated := false
	var walk func(dir string, level int) error
	walk = func(dir string, level int) error {
		f, err := ws.Open(dir)
		if err != nil {
			return err
		}
		entries, err := f.ReadDir(-1)
		f.Close()
		if err != nil {
			return err
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, de := range entries {
			if len(out) >= maxListEntries {
				truncated = true
				return nil
			}
			p := de.Name()
			if dir != "." {
				p = dir + "/" + de.Name()
			}
			e := model.FSEntry{Path: p}
			info, err := de.Info()
			if err == nil {
				e.ModTime = info.ModTime().UTC()
				if versions {
					e.Mode, e.Version = octal(info), fileVersion(info)
				}
			}
			switch {
			case de.Type()&fs.ModeSymlink != 0:
				e.Type = "symlink"
			case de.IsDir():
				e.Type = "dir"
			case de.Type().IsRegular():
				e.Type = "file"
				if info != nil {
					e.Size = info.Size()
				}
			default:
				e.Type = "other"
			}
			out = append(out, e)
			if e.Type == "dir" && level < depth {
				if err := walk(p, level+1); err != nil && !errors.Is(err, fs.ErrPermission) {
					return err
				}
			}
		}
		return nil
	}
	if err := walk(rel, 1); err != nil {
		return nil, false, err
	}
	return out, truncated, nil
}
