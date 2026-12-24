package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	"agent-sandbox/internal/model"
)

// refusal is why an operation was not done, with a code the API makes a status of.
type refusal struct {
	code    string
	msg     string
	version *string // version_mismatch: what is there now
}

func (r *refusal) Error() string { return r.msg }

func refuse(code, format string, args ...any) error {
	return &refusal{code: code, msg: fmt.Sprintf(format, args...)}
}

// failed puts err into the answer: as text, and with its code for a control plane that knows codes.
func failed(res model.FSResult, req model.FSRequest, err error) model.FSResult {
	res.OK, res.Error = false, fsError(err)
	if !req.Versions {
		return res
	}
	var r *refusal
	switch {
	case errors.As(err, &r):
		res.Code, res.Version = r.code, r.version
	case errors.Is(err, fs.ErrNotExist):
		res.Code = model.FSNotFound
	case strings.Contains(res.Error, "escapes the workspace"), errors.Is(err, syscall.ENOTDIR):
		res.Code = model.FSInvalid
	}
	return res
}

// fileVersion changes with every write of a file, its replacement, renaming and change of
// permissions: the inode and its change time, which no program sets. "" for what is no file.
func fileVersion(fi os.FileInfo) string {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || !fi.Mode().IsRegular() {
		return ""
	}
	ctime := changeTime(st)
	sum := sha256.Sum256(fmt.Appendf(nil, "%d %d %d %d", st.Ino, ctime.Nano(), fi.ModTime().UnixNano(), fi.Size()))
	return hex.EncodeToString(sum[:12])
}

// checkVersion refuses when rel is not in the state want names ("": there is no such file).
func checkVersion(ws *os.Root, rel, want string) error {
	now := ""
	fi, err := ws.Stat(rel)
	switch {
	case err == nil && !fi.Mode().IsRegular():
		return refuse(model.FSInvalid, "%s: not a file: it has no version", rel)
	case err == nil:
		now = fileVersion(fi)
	case !errors.Is(err, fs.ErrNotExist):
		return err
	}
	if now == want {
		return nil
	}
	return mismatch(rel, now)
}

func mismatch(rel, now string) error {
	msg := rel + ": was changed since that version"
	if now == "" {
		msg = rel + ": there is no such file any more"
	}
	return &refusal{code: model.FSMismatch, msg: msg, version: &now}
}

// putFile writes a blob to rel: into a temporary file beside it, then in one step to its place.
// A file that exists keeps its permissions, a new one gets req.Mode ("": 0644). With IfVersion only
// the file of that version is replaced, or none; content that is there already is a success, so a
// write whose answer was lost can be repeated.
func (c *client) putFile(ctx context.Context, ws *os.Root, rel string, req model.FSRequest) (res model.FSResult, err error) {
	if rel == "." {
		return res, refuse(model.FSInvalid, "path is required")
	}
	mode := fs.FileMode(0o644)
	if req.Mode != "" {
		m, err := strconv.ParseUint(req.Mode, 8, 32)
		if err != nil || m > 0o777 {
			return res, refuse(model.FSInvalid, "mode: not an octal number up to 0777")
		}
		mode = fs.FileMode(m)
	}
	if fi, err := ws.Stat(rel); err == nil && fi.IsDir() {
		return res, refuse(model.FSInvalid, "%s: is a directory", rel)
	}
	resp, err := c.getBlob(ctx, req.Blob)
	if err != nil {
		return res, fmt.Errorf("download: %w", err)
	}
	defer resp.Body.Close()
	if err := ws.MkdirAll(path.Dir(rel), 0o755); err != nil {
		return res, err
	}
	tmp := rel + ".agent-runner.tmp"
	_ = ws.Remove(tmp) // of a write cut short
	defer func() {
		if err != nil {
			_ = ws.Remove(tmp)
		}
	}()
	size, err := receive(ws, tmp, resp.Body, fileLimit(req))
	if err != nil {
		return res, fmt.Errorf("download: %w", err)
	}
	// Not while the files of deleted conversations are looked up and removed (erase.go).
	c.files.Lock()
	defer c.files.Unlock()
	if fi, err := ws.Stat(rel); err == nil && fi.Mode().IsRegular() {
		mode = fi.Mode().Perm()
	}
	if err := ws.Chmod(tmp, mode); err != nil {
		return res, err
	}
	switch {
	case req.IfVersion == nil:
		err = ws.Rename(tmp, rel)
	case *req.IfVersion == "":
		if err = moveNoReplace(ws, tmp, rel); errors.Is(err, fs.ErrExist) {
			err = checkVersion(ws, rel, "")
		}
	default:
		if err = checkVersion(ws, rel, *req.IfVersion); err == nil {
			err = ws.Rename(tmp, rel)
		}
	}
	var r *refusal
	if errors.As(err, &r) && r.code == model.FSMismatch && sameContent(ws, tmp, rel) {
		err = ws.Remove(tmp)
	}
	if err != nil {
		return res, err
	}
	fi, err := ws.Stat(rel)
	if err != nil {
		return res, err
	}
	res.Size, res.Mode, res.Version = size, octal(fi), new(fileVersion(fi))
	return res, nil
}

func octal(fi os.FileInfo) string { return fmt.Sprintf("%04o", fi.Mode().Perm()) }

// receive writes body to the new file name, which nobody else reads before it has its permissions.
func receive(ws *os.Root, name string, body io.Reader, limit int64) (int64, error) {
	f, err := ws.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(f, io.LimitReader(body, limit+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return 0, err
	}
	if n > limit {
		return 0, refuse(model.FSTooLarge, "too large (limit %d)", limit)
	}
	return n, nil
}

func sameContent(ws *os.Root, a, b string) bool {
	fa, err := ws.Open(a)
	if err != nil {
		return false
	}
	defer fa.Close()
	fb, err := ws.Open(b)
	if err != nil {
		return false
	}
	defer fb.Close()
	sa, errA := fa.Stat()
	sb, errB := fb.Stat()
	if errA != nil || errB != nil || !sb.Mode().IsRegular() || sa.Size() != sb.Size() {
		return false
	}
	ba, bb := make([]byte, 64<<10), make([]byte, 64<<10)
	for {
		n, errA := io.ReadFull(fa, ba)
		m, errB := io.ReadFull(fb, bb)
		if !bytes.Equal(ba[:n], bb[:m]) {
			return false
		}
		if errA != nil || errB != nil {
			return ended(errA) && ended(errB)
		}
	}
}

func ended(err error) bool { return err == io.EOF || err == io.ErrUnexpectedEOF }

// sendFile uploads the file as a blob. Its version is the one it had before it was read: of a file
// that changed meanwhile no version is told that a later write could match.
func (c *client) sendFile(ctx context.Context, ws *os.Root, rel string, req model.FSRequest) (res model.FSResult, err error) {
	f, err := ws.OpenFile(rel, os.O_RDONLY|syscall.O_NONBLOCK, 0) // a pipe has no writer to wait for
	if err != nil {
		return res, err
	}
	defer f.Close()
	fi, err := f.Stat()
	switch limit := fileLimit(req); {
	case err != nil:
		return res, err
	case fi.IsDir():
		return res, refuse(model.FSInvalid, "%s: is a directory", rel)
	case !fi.Mode().IsRegular():
		return res, refuse(model.FSInvalid, "%s: not a file", rel)
	case fi.Size() > limit:
		return res, refuse(model.FSTooLarge, "%s: too large (%d bytes, limit %d)", rel, fi.Size(), limit)
	}
	head := make([]byte, 512)
	n, err := f.ReadAt(head, 0)
	if err != nil && err != io.EOF {
		return res, err
	}
	name, err := c.putBlob(ctx, f, fi.Size())
	if err != nil {
		return res, fmt.Errorf("upload: %w", err)
	}
	res.Blob, res.Size, res.ContentType = name, fi.Size(), http.DetectContentType(head[:n])
	if req.Versions {
		res.Mode, res.Version = octal(fi), new(fileVersion(fi))
	}
	return res, nil
}

func fileLimit(req model.FSRequest) int64 {
	if req.MaxBytes > 0 {
		return req.MaxBytes
	}
	return maxFileBytes
}

// deletePath removes a file, a link itself, or a directory: with what is in it only when recursive.
func (c *client) deletePath(ws *os.Root, rel string, req model.FSRequest) error {
	if rel == "." {
		return refuse(model.FSInvalid, "the workspace itself is not deleted")
	}
	c.files.Lock()
	defer c.files.Unlock()
	fi, err := ws.Lstat(rel)
	if err != nil {
		return err
	}
	if req.IfVersion != nil {
		if err := checkVersion(ws, rel, *req.IfVersion); err != nil {
			return err
		}
	}
	if fi.IsDir() && req.Recursive {
		return ws.RemoveAll(rel)
	}
	err = ws.Remove(rel)
	if fi.IsDir() && (errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, fs.ErrExist)) {
		return refuse(model.FSNotEmpty, "%s: the directory is not empty", rel)
	}
	return err
}

// movePath renames a file, a link itself or a directory within the workspace, never over something.
func (c *client) movePath(ws *os.Root, rel string, req model.FSRequest) (res model.FSResult, err error) {
	to, err := relPath(req.To)
	if err != nil {
		return res, refuse(model.FSInvalid, "%s", err)
	}
	if rel == "." || to == "." {
		return res, refuse(model.FSInvalid, "the workspace itself is not moved")
	}
	if strings.HasPrefix(to, rel+"/") {
		return res, refuse(model.FSInvalid, "%s: cannot be moved into itself", rel)
	}
	c.files.Lock()
	defer c.files.Unlock()
	if _, err := ws.Lstat(rel); err != nil {
		return res, err
	}
	if req.IfVersion != nil {
		if err := checkVersion(ws, rel, *req.IfVersion); err != nil {
			return res, err
		}
	}
	if err := ws.MkdirAll(path.Dir(to), 0o755); err != nil {
		return res, err
	}
	if to == rel {
		return res, refuse(model.FSTargetExists, "%s: that is its path", rel)
	}
	if err := moveNoReplace(ws, rel, to); errors.Is(err, fs.ErrExist) {
		return res, refuse(model.FSTargetExists, "%s: there is something already", to)
	} else if err != nil {
		return res, err
	}
	if fi, err := ws.Lstat(to); err == nil {
		res.Version = new(fileVersion(fi))
	}
	return res, nil
}

// moveNoReplace renames from to to if there is nothing (fs.ErrExist otherwise). The kernel decides:
// nothing the agent creates at the same moment is lost.
func moveNoReplace(ws *os.Root, from, to string) error {
	fromDir, err := ws.Open(path.Dir(from))
	if err != nil {
		return err
	}
	defer fromDir.Close()
	toDir, err := ws.Open(path.Dir(to))
	if err != nil {
		return err
	}
	defer toDir.Close()
	err = renameNoReplace(int(fromDir.Fd()), path.Base(from), int(toDir.Fd()), path.Base(to))
	switch {
	case errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.ENOSYS), errors.Is(err, syscall.ENOTSUP):
		// A filesystem that cannot: look, then rename.
		if _, err := ws.Lstat(to); err == nil {
			return fs.ErrExist
		}
		return ws.Rename(from, to)
	case err != nil:
		return &os.PathError{Op: "rename", Path: from, Err: err}
	}
	return nil
}

// blobTries is how often a blob is asked for while the control plane has no memory for it.
const blobTries = 8

// getBlob opens the content of a write.
func (c *client) getBlob(ctx context.Context, name string) (*http.Response, error) {
	return c.blobCall(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/agent/blobs/"+name, nil)
	})
}

// putBlob uploads the first size bytes of f and returns the name of the blob.
func (c *client) putBlob(ctx context.Context, f io.ReaderAt, size int64) (string, error) {
	resp, err := c.blobCall(ctx, func() (*http.Request, error) {
		body := io.Reader(io.NewSectionReader(f, 0, size))
		if size == 0 {
			body = http.NoBody
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/agent/blobs", body)
		if err == nil {
			req.ContentLength = size
			req.Header.Set("Content-Type", "application/octet-stream")
		}
		return req, err
	})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		return "", err
	}
	return out.Name, nil
}

// blobCall sends what request makes, again after a 503: the control plane has too many transfers.
func (c *client) blobCall(ctx context.Context, request func() (*http.Request, error)) (*http.Response, error) {
	for try := 1; ; try++ {
		req, err := request()
		if err != nil {
			return nil, err
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 300 {
			return resp, nil
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable || try == blobTries || !sleepCtx(ctx, time.Duration(try)*250*time.Millisecond) {
			return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(b))
		}
	}
}
