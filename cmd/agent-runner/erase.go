package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"agent-sandbox/internal/model"
)

// What deleted conversations left on the volume is erased between runs: the agents' sessions, by
// their exact id, and attachments in uploads/. Only paths the supported agents are known to use, in
// the agent's home, and never through a link. Codex, OpenCode and Hermes keep conversations in a
// database that other conversations share: there the agent's own command deletes the session.

const (
	eraseCommandTime = 2 * time.Minute
	eraseRetryMin    = time.Minute
	eraseRetryMax    = time.Hour
)

type eraseRetry struct {
	at   time.Time
	wait time.Duration
}

type eraser struct {
	c     *client
	retry map[int64]eraseRetry // what could not be erased, by AgentErasure.ID
}

// erase erases what the control plane lists. done: nothing is left. What fails is tried again later
// and does not keep runs from starting.
func (e *eraser) erase(ctx context.Context) (done bool) {
	for ctx.Err() == nil {
		list, failed, code, err := e.listAndEraseFiles(ctx)
		if code == http.StatusNotFound {
			return true // a control plane of an older release
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "agent-runner: what deleted conversations left:", err)
			return false
		}
		progress, left := false, false
		for _, a := range list {
			if r, ok := e.retry[a.ID]; ok && time.Now().Before(r.at) {
				left = true
				continue
			}
			err := failed[a.ID]
			if a.Kind == model.EraseSession {
				err = eraseSession(ctx, os.Getenv("HOME"), a.Name)
			}
			if err == nil {
				_, err = e.c.do(ctx, http.MethodDelete, fmt.Sprintf("/agent/erasures/%d", a.ID), nil, nil)
			}
			if err != nil {
				wait := min(max(2*e.retry[a.ID].wait, eraseRetryMin), eraseRetryMax)
				e.retry[a.ID] = eraseRetry{time.Now().Add(wait), wait}
				left = true
				fmt.Fprintf(os.Stderr, "agent-runner: a %s of a deleted conversation is not erased, trying again in %s: %v\n", a.Kind, wait, err)
				continue
			}
			delete(e.retry, a.ID)
			progress = true
		}
		if !progress {
			return !left
		}
	}
	return false
}

// listAndEraseFiles holds off uploads: a file written under the name of a deleted one is no longer
// listed when its write gets here, so what is listed under the lock is the old file.
func (e *eraser) listAndEraseFiles(ctx context.Context) (list []model.AgentErasure, failed map[int64]error, code int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	e.c.files.Lock()
	defer e.c.files.Unlock()
	var answer struct {
		Erasures []model.AgentErasure `json:"erasures"`
	}
	if code, err = e.c.do(ctx, http.MethodGet, "/agent/erasures", nil, &answer); err != nil {
		return nil, nil, code, err
	}
	failed = map[int64]error{}
	for _, a := range answer.Erasures {
		switch a.Kind {
		case model.EraseSession:
		case model.EraseFile:
			failed[a.ID] = eraseUpload(workspaceRoot(), a.Name)
		default:
			failed[a.ID] = fmt.Errorf("unknown kind %q", a.Kind)
		}
	}
	return answer.Erasures, failed, code, nil
}

func eraseUpload(root, name string) error {
	if !strings.HasPrefix(name, model.UploadsDir) || !fs.ValidPath(name) {
		return errors.New("not a path in uploads/")
	}
	ws, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer ws.Close()
	if fi, err := ws.Lstat(name); err == nil && fi.IsDir() {
		return nil // a directory was not attached with the message
	}
	return removeUnder(ws, name)
}

// plainDir: name and every directory above it are directories, not links. Without one of them there
// is nothing to erase: false.
func plainDir(root *os.Root, name string) (bool, error) {
	if name == "." {
		return true, nil
	}
	if ok, err := plainDir(root, path.Dir(name)); !ok {
		return false, err
	}
	fi, err := root.Lstat(name)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return false, nil
	case err != nil:
		return false, err
	case fi.Mode()&fs.ModeSymlink != 0:
		return false, fmt.Errorf("%s is a link: not followed", name)
	}
	return fi.IsDir(), nil
}

// removeUnder removes name with what is in it; a link itself, not what it points to.
func removeUnder(root *os.Root, name string) error {
	if ok, err := plainDir(root, path.Dir(name)); !ok {
		return err
	}
	return root.RemoveAll(name)
}

// subdirs are the directories in name, links left out.
func subdirs(root *os.Root, name string) (out []string, err error) {
	entries, err := readDir(root, name)
	for _, d := range entries {
		if d.IsDir() {
			out = append(out, path.Join(name, d.Name()))
		}
	}
	return out, err
}

func readDir(root *os.Root, name string) ([]fs.DirEntry, error) {
	if ok, err := plainDir(root, name); !ok {
		return nil, err
	}
	return fs.ReadDir(root.FS(), name)
}

// The session ids of the supported agents. Any other string is no part of a path or a command.
var (
	uuidSession     = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`) // Claude Code, Codex
	openCodeSession = regexp.MustCompile(`^ses_[0-9A-Za-z]{1,64}$`)
	hermesSession   = regexp.MustCompile(`^(local-[0-9a-f]{64}|[0-9]{8}_[0-9]{6}_[0-9a-f]{4,32})$`)
)

// eraseSession erases one session of whichever agent has it. Without it: nothing, no error.
func eraseSession(ctx context.Context, home, id string) error {
	if fi, err := os.Lstat(home); err != nil || !fi.IsDir() {
		return fmt.Errorf("the home %q is not a directory", home)
	}
	root, err := os.OpenRoot(home)
	if err != nil {
		return err
	}
	defer root.Close()
	switch {
	case uuidSession.MatchString(id):
		err = errors.Join(eraseClaudeSession(root, home, id), eraseCodexSession(ctx, root, home, id))
	case openCodeSession.MatchString(id):
		err = eraseByCommand(ctx, root, home, "XDG_DATA_HOME", ".local/share", "opencode", id, "opencode", "session", "delete", "--standalone", id)
	case hermesSession.MatchString(id):
		err = eraseByCommand(ctx, root, home, "HERMES_HOME", ".hermes", "state.db", id, "hermes", "sessions", "delete", "--yes", id)
	default:
		fmt.Fprintln(os.Stderr, "agent-runner: a session of a deleted conversation has the id of no supported agent: its files, if any, stay")
		return nil
	}
	if err != nil {
		return err
	}
	return removeUnder(root, ".sandbox-acp-usage/"+id+".json")
}

// agentDir is where an agent keeps its state, relative to the home: what env says or def.
func agentDir(home, env, def string) (string, error) {
	dir := os.Getenv(env)
	if dir == "" {
		return def, nil
	}
	rel, err := filepath.Rel(home, dir)
	if err != nil || !fs.ValidPath(rel) {
		return "", fmt.Errorf("%s is outside the home", env)
	}
	return rel, nil
}

// eraseClaudeSession: a transcript for each directory the session ran in, and what belongs to it
// (subagents, large tool results, file versions). projects/<directory>/memory is every session's.
func eraseClaudeSession(root *os.Root, home, id string) error {
	base, err := agentDir(home, "CLAUDE_CONFIG_DIR", ".claude")
	if err != nil {
		return err
	}
	projects, err := subdirs(root, path.Join(base, "projects"))
	for _, p := range projects {
		err = errors.Join(err, removeUnder(root, path.Join(p, id+".jsonl")), removeUnder(root, path.Join(p, id)))
	}
	for _, name := range []string{"file-history/" + id, "session-env/" + id, "tasks/" + id, "todos/" + id + "-agent-" + id + ".json", "debug/" + id + ".txt"} {
		err = errors.Join(err, removeUnder(root, path.Join(base, name)))
	}
	return err
}

// eraseCodexSession: `codex delete` removes the rollout file and the rows of the thread. It fails the
// same way for a session that is not there, so the rollout file says which it was.
func eraseCodexSession(ctx context.Context, root *os.Root, home, id string) error {
	base, err := agentDir(home, "CODEX_HOME", ".codex")
	if err != nil {
		return err
	}
	if ok, err := plainDir(root, base); !ok {
		return err
	}
	_, cmdErr := eraseCommand(ctx, home, id, "codex", "delete", "--force", id)
	left, err := codexRollouts(root, base, id)
	if err != nil {
		return err
	}
	if cmdErr != nil && len(left) > 0 {
		return cmdErr
	}
	for _, f := range left {
		err = errors.Join(err, removeUnder(root, f))
	}
	return err
}

// codexRollouts are sessions/<year>/<month>/<day>/rollout-<time>-<id>.jsonl and the same file archived.
func codexRollouts(root *os.Root, base, id string) (files []string, err error) {
	dirs := []string{path.Join(base, "sessions")}
	for range 3 {
		var next []string
		for _, d := range dirs {
			sub, err := subdirs(root, d)
			if err != nil {
				return nil, err
			}
			next = append(next, sub...)
		}
		dirs = next
	}
	for _, d := range append(dirs, path.Join(base, "archived_sessions")) {
		entries, err := readDir(root, d)
		if err != nil {
			return nil, err
		}
		for _, f := range entries {
			if strings.HasPrefix(f.Name(), "rollout-") && strings.HasSuffix(f.Name(), "-"+id+".jsonl") {
				files = append(files, path.Join(d, f.Name()))
			}
		}
	}
	return files, nil
}

// eraseByCommand has the agent delete the session, if it has state here at all (dir/state).
func eraseByCommand(ctx context.Context, root *os.Root, home, env, def, state, id string, argv ...string) error {
	dir, err := agentDir(home, env, def)
	if err != nil {
		return err
	}
	if ok, err := plainDir(root, dir); !ok {
		return err
	}
	if _, err := root.Lstat(path.Join(dir, state)); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	said, err := eraseCommand(ctx, home, id, argv...)
	if err != nil && (strings.Contains(said, "Session not found: "+id) || strings.Contains(said, "No session '"+id+"'")) {
		return nil // OpenCode, Hermes: erased by an earlier attempt
	}
	return err
}

// eraseCommand runs an agent's command without a shell, in the home: in the checkout the agent would
// read the repository's configuration.
func eraseCommand(ctx context.Context, home, id string, argv ...string) (said string, err error) {
	bin, err := exec.LookPath(argv[0])
	if err != nil {
		return "", err
	}
	cctx, cancel := context.WithTimeout(ctx, eraseCommandTime)
	defer cancel()
	cmd := exec.CommandContext(cctx, bin, argv[1:]...)
	cmd.Dir = home
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return signalGroup(cmd, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	var tail tailWriter
	cmd.Stdout, cmd.Stderr = &tail, &tail
	if err := cmd.Start(); err != nil {
		return "", err
	}
	err = cmd.Wait()
	endGroup(ctx, cmd)
	if err != nil {
		err = fmt.Errorf("%s: %w: %s", strings.Join(argv[:2], " "), err, strings.ReplaceAll(tail.last(), id, "<session>"))
	}
	return string(tail.b), err
}
