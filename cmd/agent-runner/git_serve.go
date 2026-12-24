package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"agent-sandbox/internal/model"
)

// gitSlots bounds the git operations at a time: each is a few processes in the agent's pod.
var gitSlots = make(chan struct{}, 4)

// serveGit does one git operation. Its answer travels as a blob: JSON, or a file's content.
func (c *client) serveGit(ctx context.Context, root string, req model.FSRequest) model.FSResult {
	res := model.FSResult{Request: req.ID}
	if req.Git == nil {
		return failed(res, req, errors.New(model.FSUnknownOp+req.Op))
	}
	select {
	case gitSlots <- struct{}{}:
		defer func() { <-gitSlots }()
	case <-ctx.Done():
		return failed(res, req, ctx.Err())
	}
	if !req.Until.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, req.Until)
		defer stop()
	}
	name, size, err := c.git(ctx, root, req)
	if err != nil {
		return failed(res, req, err)
	}
	res.OK, res.Blob, res.Size = true, name, size
	return res
}

func (c *client) git(ctx context.Context, root string, req model.FSRequest) (blob string, size int64, err error) {
	rel, err := relPath(req.Path)
	if err != nil {
		return "", 0, refuse(model.FSInvalid, "%s", err)
	}
	upload := ctx
	if req.Git.Do != model.GitDoPull {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, gitReadTime)
		defer stop()
	}
	g, err := openGit(ctx, root, rel)
	if err != nil {
		return "", 0, err
	}
	defer g.close()
	var out any
	switch q := req.Git; q.Do {
	case model.GitDoStatus:
		out, err = g.status(ctx)
	case model.GitDoCommits:
		out, err = g.commits(ctx, q.Limit)
	case model.GitDoHistory:
		out, err = g.history(ctx, q.Limit)
	case model.GitDoDiff:
		out, err = g.diff(ctx, q.Rev)
	case model.GitDoPull:
		out, err = g.pull(ctx, q.Branch, q.Rev)
	case model.GitDoContent:
		f, ferr := os.Create(filepath.Join(g.own, "content"))
		if ferr != nil {
			return "", 0, ferr
		}
		defer f.Close()
		if err := g.content(ctx, q.Rev, fileLimit(req), f); err != nil {
			return "", 0, err
		}
		if size, err = f.Seek(0, io.SeekCurrent); err != nil {
			return "", 0, err
		}
		blob, err = c.putBlob(upload, f, size)
		return blob, size, err
	default:
		err = fmt.Errorf("%sgit %s", model.FSUnknownOp, q.Do)
	}
	if err != nil {
		return "", 0, err
	}
	b, err := json.Marshal(out)
	if err != nil {
		return "", 0, err
	}
	blob, err = c.putBlob(upload, bytes.NewReader(b), int64(len(b)))
	return blob, int64(len(b)), err
}
