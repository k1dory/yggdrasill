package httpapi

import (
	"bytes"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"path"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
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

// writeUpload writes one attachment into the workspace.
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
	return p.writeWorkspaceFile(r, sb.ID, model.FSRequest{Path: target, Mode: newFileMode}, data.Bytes(), done)
}
