package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"agent-sandbox/internal/model"
)

// Git for the API. The agent, or a repository it cloned, may have set commands that git runs by
// itself: hooks, fsmonitor, filters, textconv, external diffs, an ssh command, a credential helper,
// gpg. They are not switched off one by one. Git works in a git directory of the runner's own, made
// for one request, with a configuration of the runner's own; of the repository it gets the objects, a
// copy of the index, the commit HEAD points to and the few settings below that name no command. Only
// where refs are read or set is git given the repository's own directory: `rev-parse`, `symbolic-ref`
// and `update-ref` run nothing but the reference-transaction hook, which is off.

const (
	gitReadTime  = 30 * time.Second
	gitMaxOutput = 16 << 20
	gitMaxIndex  = 256 << 20
)

// gitKeeps are the settings of the repository that count: how files are stored, no commands.
var gitKeeps = []string{"core.autocrlf", "core.eol", "core.filemode", "core.symlinks", "core.ignorecase", "core.precomposeunicode"}

const gitOwnConfig = `[core]
	bare = false
	hooksPath = /dev/null
	fsmonitor = false
	untrackedCache = false
	splitIndex = false
	quotePath = false
[gc]
	auto = 0
[maintenance]
	auto = false
[submodule]
	recurse = false
[fetch]
	recurseSubmodules = false
	writeCommitGraph = false
[http]
	followRedirects = false
[protocol]
	allow = never
[protocol "https"]
	allow = always
`

type gitRepo struct {
	bin     string
	root    string // the workspace, links resolved
	top     string // the working tree
	dir     string // its git directory
	common  string // the one with objects and settings (another one for a linked working tree)
	objects string
	path    string // what was asked for, relative to top ("": the working tree)
	own     string // the runner's own git directory

	head, branch string // branch "": detached; head "": no commit yet
	conf         map[string][]string
}

func gitRefuse(code, format string, args ...any) error { return refuse(code, format, args...) }

func inside(root, p string) bool { return p == root || strings.HasPrefix(p, root+"/") }

// resolve follows links; what they lead to outside the workspace is refused.
func resolve(root, p string) (string, error) {
	real, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", err
	}
	if !inside(root, real) {
		return "", gitRefuse(model.GitUnsupported, "the repository refers to something outside the workspace")
	}
	return real, nil
}

// openGit finds the repository rel is in: in its directory or one above. close removes what was made.
func openGit(ctx context.Context, workspace, rel string) (g *gitRepo, err error) {
	g = &gitRepo{conf: map[string][]string{}}
	if g.root, err = filepath.EvalSymlinks(workspace); err != nil {
		return nil, err
	}
	if g.bin, err = gitBinary(); err != nil {
		return nil, err
	}
	asked := filepath.Join(g.root, rel)
	if rel == "." {
		if d := filepath.Clean(repoDir()); inside(filepath.Clean(workspace), d) {
			asked = d
		}
	}
	if err := g.find(asked); err != nil {
		return nil, err
	}
	if err := g.readSettings(ctx); err != nil {
		return nil, err
	}
	if g.own, err = os.MkdirTemp("", "agent-runner-git-"); err != nil {
		return nil, err
	}
	if err := g.makeOwn(); err != nil {
		g.close()
		return nil, err
	}
	return g, nil
}

func (g *gitRepo) close() {
	if g.own != "" {
		_ = os.RemoveAll(g.own)
	}
}

// gitBinary is the system's git, wherever the agent may have put another one.
func gitBinary() (string, error) {
	for _, d := range []string{"/usr/local/bin", "/usr/bin", "/bin"} {
		if fi, err := os.Stat(d + "/git"); err == nil && fi.Mode().IsRegular() && fi.Mode()&0o111 != 0 {
			return d + "/git", nil
		}
	}
	return exec.LookPath("git")
}

func (g *gitRepo) find(asked string) error {
	dir, rest := asked, ""
	if fi, err := os.Lstat(asked); err != nil || !fi.IsDir() {
		// A file, one that is gone, or a link: the repository is that of the directory it is in.
		dir, rest = filepath.Dir(asked), filepath.Base(asked)
	}
	real, err := filepath.EvalSymlinks(dir)
	for errors.Is(err, fs.ErrNotExist) && inside(g.root, filepath.Dir(dir)) {
		dir, rest = filepath.Dir(dir), filepath.Join(filepath.Base(dir), rest)
		real, err = filepath.EvalSymlinks(dir)
	}
	if err != nil {
		return err
	}
	if !inside(g.root, real) {
		return refuse(model.FSInvalid, "path escapes the workspace")
	}
	for g.top = real; ; g.top = filepath.Dir(g.top) {
		if !inside(g.root, g.top) {
			return gitRefuse(model.GitNoRepository, "not in a git repository")
		}
		if _, err := os.Lstat(filepath.Join(g.top, ".git")); err == nil {
			break
		}
	}
	if g.path, err = filepath.Rel(g.top, filepath.Join(real, rest)); err != nil {
		return err
	}
	if g.path == "." {
		g.path = ""
	}
	if g.dir, err = resolve(g.root, filepath.Join(g.top, ".git")); err != nil {
		return err
	}
	if fi, err := os.Stat(g.dir); err != nil {
		return err
	} else if !fi.IsDir() { // a submodule or a linked working tree: "gitdir: <path>"
		to, ok := strings.CutPrefix(readLine(g.dir), "gitdir: ")
		if !ok {
			return gitRefuse(model.GitNoRepository, "not in a git repository: .git is a file and names no directory")
		}
		if g.dir, err = resolve(g.root, from(filepath.Dir(g.dir), to)); err != nil {
			return err
		}
	}
	g.common = g.dir
	if to := readLine(filepath.Join(g.dir, "commondir")); to != "" {
		if g.common, err = resolve(g.root, from(g.dir, to)); err != nil {
			return err
		}
	}
	if g.objects, err = resolve(g.root, filepath.Join(g.common, "objects")); errors.Is(err, fs.ErrNotExist) {
		return gitRefuse(model.GitNoRepository, "not in a git repository: .git has no objects")
	} else if err != nil {
		return err
	}
	return g.checkObjects(g.objects, 0)
}

func from(dir, p string) string {
	if filepath.IsAbs(p) {
		return p
	}
	return filepath.Join(dir, p)
}

// readLine is the first line of a small file, "" when there is none.
func readLine(name string) string {
	b, err := readSmall(name, 8<<10)
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(string(b), "\n")
	return strings.TrimSpace(line)
}

func readSmall(name string, limit int64) ([]byte, error) {
	if fi, err := os.Lstat(name); err != nil {
		return nil, err
	} else if !fi.Mode().IsRegular() || fi.Size() > limit {
		return nil, fmt.Errorf("%s: not a file of at most %d bytes", filepath.Base(name), limit)
	}
	return os.ReadFile(name)
}

// checkObjects refuses objects that are kept outside the workspace: alternates, or links.
func (g *gitRepo) checkObjects(dir string, depth int) error {
	if depth > 5 {
		return gitRefuse(model.GitUnsupported, "the repository's objects refer to others too many times over")
	}
	var look func(d string, sub bool) error
	look = func(d string, sub bool) error {
		entries, err := os.ReadDir(d)
		if err != nil {
			return err
		}
		for _, e := range entries {
			p := filepath.Join(d, e.Name())
			if e.Type()&fs.ModeSymlink != 0 {
				if _, err := resolve(g.root, p); err != nil {
					return gitRefuse(model.GitUnsupported, "an object of the repository is a link that leads outside the workspace, or nowhere")
				}
			} else if e.IsDir() && sub {
				if err := look(p, false); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := look(dir, true); err != nil {
		return err
	}
	name := filepath.Join(dir, "info", "alternates")
	if _, err := os.Lstat(name); errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	b, err := readSmall(name, 64<<10)
	if err != nil {
		return gitRefuse(model.GitUnsupported, "the repository's alternates cannot be read")
	}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimRight(line, "\n")
		if line == "" || line[0] == '#' {
			continue
		}
		if line[0] == '"' {
			return gitRefuse(model.GitUnsupported, "the repository's alternates have a quoted path")
		}
		alt, err := resolve(g.root, from(dir, line))
		if errors.Is(err, fs.ErrNotExist) {
			continue // git goes on without it as well
		}
		if err == nil {
			err = g.checkObjects(alt, depth+1)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *gitRepo) readSettings(ctx context.Context) error {
	config, err := resolve(g.root, filepath.Join(g.common, "config"))
	if err == nil {
		// Not what it includes: that may be any file.
		out, _, err := g.exec(ctx, gitCall{args: []string{"config", "--file", config, "--no-includes", "-z", "--list"}, dir: g.root})
		if err != nil {
			return fmt.Errorf("the repository's configuration: %w", err)
		}
		for kv := range strings.SplitSeq(string(out), "\x00") {
			if k, v, ok := strings.Cut(kv, "\n"); ok {
				g.conf[k] = append(g.conf[k], v)
			}
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if g.head, err = g.ref(ctx, "HEAD"); err != nil {
		return err
	}
	out, _, err := g.exec(ctx, gitCall{args: []string{"symbolic-ref", "-q", "HEAD"}, repo: true})
	if err == nil {
		g.branch = strings.TrimPrefix(strings.TrimSpace(string(out)), "refs/heads/")
	} else if !isExit(err, 1) {
		return err
	}
	return nil
}

func (g *gitRepo) setting(key string) string {
	if v := g.conf[key]; len(v) > 0 {
		return v[len(v)-1]
	}
	return ""
}

var shaRe = regexp.MustCompile(`^([0-9a-f]{40}|[0-9a-f]{64})$`)

// ref is the commit a ref of the repository points to, "" when there is no such ref.
func (g *gitRepo) ref(ctx context.Context, name string) (string, error) {
	out, _, err := g.exec(ctx, gitCall{args: []string{"rev-parse", "-q", "--verify", "--end-of-options", name}, repo: true})
	sha := strings.TrimSpace(string(out))
	if isExit(err, 1) || err == nil && !shaRe.MatchString(sha) {
		return "", nil
	}
	return sha, err
}

func (g *gitRepo) makeOwn() error {
	for _, d := range []string{"refs", "objects", "info", "hooks"} {
		if err := os.Mkdir(filepath.Join(g.own, d), 0o700); err != nil {
			return err
		}
	}
	conf := gitOwnConfig
	format := "0"
	if f := g.setting("extensions.objectformat"); f != "" {
		if f != "sha1" && f != "sha256" {
			return gitRefuse(model.GitUnsupported, "the repository's object format is not known")
		}
		conf, format = conf+"[extensions]\n\tobjectFormat = "+f+"\n", "1"
	}
	conf += "[core]\n\trepositoryFormatVersion = " + format + "\n"
	for _, k := range gitKeeps {
		if v := g.setting(k); v != "" {
			conf += "\t" + strings.TrimPrefix(k, "core.") + " = " + gitQuote(v) + "\n"
		}
	}
	// One that is not born yet has no commit to name.
	head := "ref: refs/heads/none"
	if g.head != "" {
		head = g.head
	}
	for name, content := range map[string]string{"config": conf, "HEAD": head + "\n"} {
		if err := os.WriteFile(filepath.Join(g.own, name), []byte(content), 0o600); err != nil {
			return err
		}
	}
	copies := map[string]int64{"index": gitMaxIndex, "info/exclude": 1 << 20, "info/attributes": 1 << 20, "shallow": 16 << 20}
	shared, _ := filepath.Glob(filepath.Join(g.dir, "sharedindex.*"))
	for _, s := range shared {
		copies[filepath.Base(s)] = gitMaxIndex
	}
	for name, limit := range copies {
		src := filepath.Join(g.common, name)
		if strings.Contains(name, "index") {
			src = filepath.Join(g.dir, name)
		}
		if err := copyRegular(src, filepath.Join(g.own, name), limit); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return gitRefuse(model.GitUnsupported, "the repository's %s: %v", name, err)
		}
	}
	return nil
}

func gitQuote(v string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\t", `\t`).Replace(v) + `"`
}

func copyRegular(from, to string, limit int64) error {
	fi, err := os.Lstat(from)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() || fi.Size() > limit {
		return fmt.Errorf("not a file of at most %d bytes", limit)
	}
	src, err := os.Open(from)
	if err != nil {
		return err
	}
	defer src.Close()
	dst, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, io.LimitReader(src, limit))
	if err = errors.Join(err, dst.Close()); err != nil {
		return err
	}
	// Git compares the files' times with the index's own.
	return os.Chtimes(to, fi.ModTime(), fi.ModTime())
}

// gitCall is one git command.
type gitCall struct {
	args  []string
	repo  bool // with the repository's own git directory: refs only
	dir   string
	env   []string
	stdin io.Reader
	max   int       // bytes of output, the rest is cut (0: gitMaxOutput)
	to    io.Writer // the output goes here instead
}

type gitError struct {
	cmd    string
	err    error
	stderr string
}

func (e *gitError) Error() string {
	msg := e.stderr
	for line := range strings.Lines(e.stderr) {
		if l := strings.TrimSpace(line); strings.HasPrefix(l, "fatal: ") || strings.HasPrefix(l, "error: ") {
			msg = l[7:]
			break
		}
	}
	if msg = strings.TrimSpace(msg); msg == "" {
		msg = e.err.Error()
	}
	return "git " + e.cmd + ": " + withoutUser(msg)
}

func (e *gitError) Unwrap() error { return e.err }

var urlUser = regexp.MustCompile(`://[^/\s'"]*@`)

// withoutUser takes user and password out of the addresses in a text.
func withoutUser(s string) string { return urlUser.ReplaceAllString(s, "://") }

func isExit(err error, code int) bool {
	var ee *exec.ExitError
	return errors.As(err, &ee) && ee.ExitCode() == code
}

func (g *gitRepo) git(ctx context.Context, args ...string) ([]byte, error) {
	out, cut, err := g.exec(ctx, gitCall{args: args})
	if err == nil && cut {
		err = fmt.Errorf("git %s: more than %d bytes of output", args[0], gitMaxOutput)
	}
	return out, err
}

// exec runs git. In the runner's process group: what a harness leaves behind is told by its own.
func (g *gitRepo) exec(ctx context.Context, call gitCall) (out []byte, cut bool, err error) {
	cctx, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(cctx, g.bin, call.args...)
	cmd.Dir = g.top
	if call.dir != "" {
		cmd.Dir = call.dir
	}
	cmd.Env = append([]string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=/nonexistent", "LC_ALL=C",
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_ATTR_NOSYSTEM=1", "GIT_OPTIONAL_LOCKS=0", "GIT_NO_LAZY_FETCH=1",
		"GIT_NO_REPLACE_OBJECTS=1", "GIT_TERMINAL_PROMPT=0", "GIT_LITERAL_PATHSPECS=1", "GIT_PAGER=cat"}, call.env...)
	switch {
	case call.repo:
		cmd.Env = append(cmd.Env, "GIT_DIR="+g.dir, "GIT_WORK_TREE="+g.top,
			"GIT_CONFIG_COUNT=2", "GIT_CONFIG_KEY_0=core.hooksPath", "GIT_CONFIG_VALUE_0=/dev/null", "GIT_CONFIG_KEY_1=core.fsmonitor", "GIT_CONFIG_VALUE_1=false")
	case g.own != "":
		cmd.Env = append([]string{"GIT_DIR=" + g.own, "GIT_WORK_TREE=" + g.top, "GIT_OBJECT_DIRECTORY=" + g.objects}, cmd.Env...)
	}
	cmd.Stdin = call.stdin
	cmd.WaitDelay = 5 * time.Second // git's helpers hold its output
	stderr := &headBytes{max: 64 << 10}
	limit := call.max
	if limit == 0 {
		limit = gitMaxOutput
	}
	stdout := &headBytes{max: limit, over: stop}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if call.to != nil {
		cmd.Stdout = call.to
	}
	err = cmd.Run()
	if stdout.cut {
		return stdout.b, true, nil // stopped here
	}
	if ctx.Err() != nil {
		return nil, false, gitRefuse(model.GitTooLong, "git %s took too long", call.args[0])
	}
	if err != nil {
		return stdout.b, false, &gitError{call.args[0], err, string(stderr.b)}
	}
	return stdout.b, false, nil
}

// headBytes keeps the first max bytes; over is called when there are more.
type headBytes struct {
	b    []byte
	max  int
	cut  bool
	over func()
}

func (h *headBytes) Write(p []byte) (int, error) {
	if room := h.max - len(h.b); len(p) > room {
		h.b, h.cut = append(h.b, p[:room]...), true
		if h.over != nil {
			h.over()
		}
		return len(p), nil
	}
	h.b = append(h.b, p...)
	return len(p), nil
}

// inWorkspace is a path of the repository relative to the workspace.
func (g *gitRepo) inWorkspace(p string) string {
	rel, err := filepath.Rel(g.root, filepath.Join(g.top, p))
	if err != nil {
		return p
	}
	return rel
}

// paths are the arguments that confine a command to what was asked for.
func (g *gitRepo) paths() []string {
	if g.path == "" {
		return []string{"--"}
	}
	return []string{"--", g.path}
}

func (g *gitRepo) origin() string {
	if v := g.conf["remote.origin.url"]; len(v) > 0 {
		return v[0]
	}
	return ""
}

// publicOrigin is origin without user, password and query. What has none of them (a path, host:path)
// stays as it is, without the user of user@host:path.
func (g *gitRepo) publicOrigin() string {
	o := g.origin()
	if strings.Contains(o, "://") {
		u, err := url.Parse(o)
		if err != nil {
			return ""
		}
		u.User, u.RawQuery, u.Fragment = nil, "", ""
		return u.String()
	}
	if at := strings.LastIndexByte(o, '@'); at >= 0 && strings.IndexByte(o[at:], ':') > 0 {
		return o[at+1:]
	}
	return o
}

// upstream is the ref the branch follows, "" when it follows none of origin.
func (g *gitRepo) upstream() (branch string) {
	if g.branch == "" || g.setting("branch."+g.branch+".remote") != "origin" {
		return ""
	}
	return strings.TrimPrefix(g.setting("branch."+g.branch+".merge"), "refs/heads/")
}

func (g *gitRepo) status(ctx context.Context) (*model.GitStatus, error) {
	st := &model.GitStatus{Repo: g.inWorkspace(""), Head: g.head, Origin: g.publicOrigin(), Files: []model.GitFile{}}
	if g.branch != "" {
		st.Branch = &g.branch
	}
	if up := g.upstream(); up != "" {
		sha, err := g.ref(ctx, "refs/remotes/origin/"+up)
		if err != nil {
			return nil, err
		}
		if st.Upstream = "origin/" + up; sha != "" && g.head != "" {
			out, err := g.git(ctx, "rev-list", "--left-right", "--count", g.head+"..."+sha)
			if err != nil {
				return nil, err
			}
			if _, err := fmt.Sscan(string(out), &st.Ahead, &st.Behind); err != nil {
				return nil, err
			}
		}
	}
	files, dirty, truncated, err := g.changes(ctx, "all", g.paths()...)
	if err != nil {
		return nil, err
	}
	st.Files, st.Dirty, st.Truncated = files, dirty, truncated
	return st, nil
}

var gitStatusName = map[byte]string{'M': "modified", 'A': "added", 'D': "deleted", 'R': "renamed", 'C': "copied", 'T': "type_changed"}

// changes is `git status`. dirty: a file git knows is changed.
func (g *gitRepo) changes(ctx context.Context, untracked string, paths ...string) (files []model.GitFile, dirty, truncated bool, err error) {
	out, cut, err := g.exec(ctx, gitCall{args: append([]string{"status", "--porcelain=v2", "-z", "--untracked-files=" + untracked, "--ignore-submodules=all", "--find-renames"}, paths...)})
	if err != nil {
		return nil, false, false, err
	}
	files = []model.GitFile{}
	fields := strings.Split(string(out), "\x00")
	for i := 0; i < len(fields)-1; i++ {
		var f model.GitFile
		switch line := fields[i]; {
		case strings.HasPrefix(line, "? "):
			f = model.GitFile{Path: line[2:], Status: "untracked", Unstaged: true}
		case strings.HasPrefix(line, "u "):
			p := strings.SplitN(line, " ", 11)
			f = model.GitFile{Path: p[len(p)-1], Status: "conflict", Unstaged: true}
			dirty = true
		case strings.HasPrefix(line, "1 "), strings.HasPrefix(line, "2 "):
			n := 9
			if line[0] == '2' {
				n = 10
			}
			p := strings.SplitN(line, " ", n)
			if len(p) < n || len(p[1]) != 2 {
				return nil, false, false, errors.New("git status: an answer that is not understood")
			}
			x, y := p[1][0], p[1][1]
			f = model.GitFile{Path: p[n-1], Staged: x != '.', Unstaged: y != '.', Status: gitStatusName[x]}
			if x == '.' || y == 'D' {
				f.Status = gitStatusName[y]
			}
			if line[0] == '2' && i+1 < len(fields) {
				i++
				f.OldPath = g.inWorkspace(fields[i])
			}
			dirty = true
		default:
			continue
		}
		if len(files) == model.GitMaxStatus {
			truncated = true
			if dirty {
				break
			}
			continue
		}
		f.Path = g.inWorkspace(f.Path)
		files = append(files, f)
	}
	return files, dirty, truncated || cut, nil
}

// remoteHead is origin's default branch as last fetched: what origin/HEAD says, else main or master.
func (g *gitRepo) remoteHead(ctx context.Context) (string, error) {
	for _, name := range []string{"HEAD", "main", "master"} {
		if sha, err := g.ref(ctx, "refs/remotes/origin/"+name); sha != "" || err != nil {
			return sha, err
		}
	}
	return "", nil
}

const gitFormat = "%x1e%H%x1f%T%x1f%at%x1f%an%x1f%s"

func parseCommit(s string) (c model.GitCommit, ok bool) {
	p := strings.SplitN(strings.TrimPrefix(s, "\x1e"), "\x1f", 5)
	if len(p) != 5 {
		return c, false
	}
	ts, _ := strconv.ParseInt(p[2], 10, 64)
	return model.GitCommit{SHA: p[0], Tree: p[1], TS: ts, Author: valid(p[3]), Subject: valid(p[4]), Pushed: true}, true
}

func valid(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

func (g *gitRepo) commits(ctx context.Context, limit int) (*model.GitCommits, error) {
	res := &model.GitCommits{Commits: []model.GitCommit{}}
	remote := ""
	var err error
	if g.origin() != "" {
		if remote, err = g.remoteHead(ctx); err != nil {
			return nil, err
		}
	}
	var refs []string
	for _, r := range []string{g.head, remote} {
		if r != "" {
			refs = append(refs, r)
		}
	}
	if len(refs) == 0 {
		return res, nil
	}
	out, err := g.git(ctx, append([]string{"log", "-z", "--no-show-signature", "-n", strconv.Itoa(limit + 1), "--format=" + gitFormat}, refs...)...)
	if err != nil {
		return nil, err
	}
	own := map[string]bool{}
	if remote != "" && g.head != "" {
		list, err := g.git(ctx, "rev-list", "-n", "100000", g.head, "^"+remote)
		if err != nil {
			return nil, err
		}
		for sha := range strings.FieldsSeq(string(list)) {
			own[sha] = true
		}
	}
	for s := range strings.SplitSeq(string(out), "\x00") {
		c, ok := parseCommit(s)
		if !ok {
			continue
		}
		if len(res.Commits) == limit {
			res.Truncated = true
			break
		}
		// An origin nothing was fetched from has none of them.
		c.Pushed = g.origin() == "" || remote != "" && !own[c.SHA]
		res.Commits = append(res.Commits, c)
	}
	return res, nil
}

func (g *gitRepo) history(ctx context.Context, limit int) (*model.GitHistory, error) {
	if g.path == "" {
		return nil, refuse(model.FSInvalid, "path: a file is required")
	}
	res := &model.GitHistory{Versions: []model.GitVersion{}}
	files, _, _, err := g.changes(ctx, "normal", "--", g.path)
	if err != nil {
		return nil, err
	}
	if res.Modified = len(files) > 0; g.head == "" {
		return res, nil
	}
	out, err := g.git(ctx, "log", "-z", "--no-show-signature", "--follow", "-M", "--name-status", "--no-ext-diff", "--no-textconv",
		"-n", strconv.Itoa(limit+1), "--format="+gitFormat, g.head, "--", g.path)
	if err != nil {
		return nil, err
	}
	// "\x1e<commit>" "\n<status>" "<path>" ["<new path>"], each ended by a zero byte.
	path := g.path
	fields := strings.Split(string(out), "\x00")
	for i := 0; i < len(fields); i++ {
		c, ok := parseCommit(fields[i])
		if !ok {
			continue
		}
		if len(res.Versions) == limit {
			res.Truncated = true
			break
		}
		before := path
		if i+2 < len(fields) && !strings.HasPrefix(fields[i+1], "\x1e") {
			switch status := strings.TrimPrefix(fields[i+1], "\n"); {
			case status != "" && strings.Contains("RC", status[:1]) && i+3 < len(fields):
				before, path = fields[i+2], fields[i+3]
				i += 3
			default:
				path, before = fields[i+2], fields[i+2]
				i += 2
			}
		}
		res.Versions = append(res.Versions, model.GitVersion{SHA: c.SHA, TS: c.TS, Author: c.Author, Subject: c.Subject, Path: g.inWorkspace(path)})
		path = before
	}
	return res, nil
}

var revRe = regexp.MustCompile(`^[0-9a-f]{7,64}$`)

func (g *gitRepo) commit(ctx context.Context, rev string) (string, error) {
	if !revRe.MatchString(rev) {
		return "", refuse(model.FSInvalid, "rev: 7 to 64 hexadecimal digits of a commit")
	}
	out, err := g.git(ctx, "rev-parse", "-q", "--verify", "--end-of-options", rev+"^{commit}")
	var ge *gitError
	if errors.As(err, &ge) {
		return "", refuse(model.FSNotFound, "there is no commit %s", rev)
	}
	return strings.TrimSpace(string(out)), err
}

// content writes the file as it was in a commit to w.
func (g *gitRepo) content(ctx context.Context, rev string, limit int64, w io.Writer) error {
	if g.path == "" {
		return refuse(model.FSInvalid, "path: a file is required")
	}
	sha, err := g.commit(ctx, rev)
	if err != nil {
		return err
	}
	object := sha + ":" + g.path
	out, err := g.git(ctx, "cat-file", "-t", object)
	var ge *gitError
	if errors.As(err, &ge) || err == nil && strings.TrimSpace(string(out)) != "blob" {
		return refuse(model.FSNotFound, "there is no file %s in %s", g.inWorkspace(g.path), rev)
	}
	if err != nil {
		return err
	}
	if out, err = g.git(ctx, "cat-file", "-s", object); err != nil {
		return err
	}
	if size, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); size > limit {
		return refuse(model.FSTooLarge, "%s: too large (%d bytes, limit %d)", g.inWorkspace(g.path), size, limit)
	}
	_, _, err = g.exec(ctx, gitCall{args: []string{"cat-file", "blob", object}, to: w})
	return err
}

// emptyTree is the tree without files, which every repository has.
func (g *gitRepo) emptyTree(ctx context.Context) (string, error) {
	out, _, err := g.exec(ctx, gitCall{args: []string{"hash-object", "-t", "tree", "--stdin"}, stdin: strings.NewReader("")})
	return strings.TrimSpace(string(out)), err
}

// diff is what is not committed, with the files git does not know as added, or what a commit changed
// (a merge: against its first parent).
func (g *gitRepo) diff(ctx context.Context, rev string) (*model.GitDiff, error) {
	res := &model.GitDiff{Files: []model.GitFile{}}
	var what []string
	if rev == "" {
		base := g.head
		if base == "" {
			var err error
			if base, err = g.emptyTree(ctx); err != nil {
				return nil, err
			}
		}
		unknown, cut, err := g.exec(ctx, gitCall{args: append([]string{"ls-files", "-z", "--others", "--exclude-standard"}, g.paths()...), max: 4 << 20})
		if err != nil {
			return nil, err
		}
		names := strings.SplitAfter(string(unknown), "\x00")
		names = names[:len(names)-1]
		names = slices.DeleteFunc(names, func(n string) bool { return strings.HasSuffix(n, "/\x00") }) // a repository of its own
		if len(names) > model.GitMaxStatus {
			names, cut = names[:model.GitMaxStatus], true
		}
		if res.Truncated = cut; len(names) > 0 {
			// Into the copy of the index, without their content.
			if _, _, err := g.exec(ctx, gitCall{args: []string{"add", "--intent-to-add", "--pathspec-from-file=-", "--pathspec-file-nul"}, stdin: strings.NewReader(strings.Join(names, ""))}); err != nil {
				return nil, err
			}
		}
		what = []string{base}
	} else {
		sha, err := g.commit(ctx, rev)
		if err != nil {
			return nil, err
		}
		parent, err := g.git(ctx, "rev-parse", "-q", "--verify", "--end-of-options", sha+"^")
		base := strings.TrimSpace(string(parent))
		if isExit(err, 1) {
			base, err = g.emptyTree(ctx)
		}
		if err != nil {
			return nil, err
		}
		what = []string{base, sha}
	}
	args := func(more ...string) []string {
		all := append([]string{"diff", "--no-ext-diff", "--no-textconv", "--no-color", "--ignore-submodules=all", "-M"}, more...)
		return append(append(all, what...), g.paths()...)
	}
	list, cut, err := g.exec(ctx, gitCall{args: args("--name-status", "-z")})
	if err != nil {
		return nil, err
	}
	res.Truncated = res.Truncated || cut
	fields := strings.Split(string(list), "\x00")
	for i := 0; i+1 < len(fields) && fields[i] != ""; i += 2 {
		f := model.GitFile{Status: gitStatusName[fields[i][0]], Path: g.inWorkspace(fields[i+1])}
		if strings.Contains("RC", fields[i][:1]) && i+2 < len(fields) {
			f.OldPath, f.Path = f.Path, g.inWorkspace(fields[i+2])
			i++
		}
		if f.Status == "" {
			f.Status = "conflict"
		}
		if len(res.Files) == model.GitMaxStatus {
			res.Truncated = true
			break
		}
		res.Files = append(res.Files, f)
	}
	out, cut, err := g.exec(ctx, gitCall{args: args(), max: model.GitMaxDiff})
	if err != nil {
		return nil, err
	}
	if cut {
		out, res.Truncated = out[:bytes.LastIndexByte(out, '\n')+1], true
	}
	res.Diff = valid(string(out))
	return res, nil
}
