package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"agent-sandbox/internal/model"
)

// The pull of the API: the branch that is checked out goes forward to a commit of the same branch of
// origin, or nothing changes at all. Everything that can refuse is asked before the first file is
// written. A runner that dies on the way leaves a journal in the git directory, and the next pull puts
// the files back first.

const (
	gitFetchTime = 2 * time.Minute
	gitMergeTime = 5 * time.Minute
	gitJournal   = "agent-runner-pull" // "<old> <new>": the pull that is changing the working tree
	gitLockAge   = time.Minute         // an index.lock this old is nobody's
)

// workingTree is held by a run, and by a pull: neither starts while the other is at the files.
var workingTree = make(treeLock, 1)

type treeLock chan struct{}

func (l treeLock) TryLock() bool {
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

// Lock waits for the lock as long as ctx lasts: false without it.
func (l treeLock) Lock(ctx context.Context) bool {
	select {
	case l <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (l treeLock) Unlock() { <-l }

var runnerStart = time.Now()

func (g *gitRepo) pull(ctx context.Context, branch, sha string) (*model.GitPull, error) {
	if !workingTree.TryLock() {
		return nil, gitRefuse(model.GitRunActive, "a run is active in the sandbox: pull when it is over")
	}
	defer workingTree.Unlock()
	if sha != "" && !revRe.MatchString(sha) {
		return nil, refuse(model.FSInvalid, "sha: 7 to 64 hexadecimal digits of a commit")
	}
	if g.setting("extensions.partialclone") != "" || g.setting("core.sparsecheckout") == "true" {
		return nil, gitRefuse(model.GitUnsupported, "a partial clone or a sparse checkout is not pulled")
	}
	if branch != "" && branch != g.branch {
		now := "no branch"
		if g.branch != "" {
			now = "the branch " + g.branch
		}
		return nil, gitRefuse(model.GitOtherBranch, "%s is checked out, not %s", now, branch)
	}
	up := g.upstream()
	if up == "" || g.head == "" {
		return nil, gitRefuse(model.GitNoUpstream, "what is checked out follows no branch of origin")
	}
	for _, b := range []string{up, g.branch} {
		if _, err := g.git(ctx, "check-ref-format", "refs/heads/"+b); err != nil {
			return nil, gitRefuse(model.GitNoUpstream, "not a name of a branch: %q", b)
		}
	}
	if err := g.checkWrites("refs/heads/"+g.branch, "refs/remotes/origin/"+up); err != nil {
		return nil, err
	}
	if err := g.recover(ctx); err != nil {
		return nil, err
	}
	res := &model.GitPull{From: g.head, To: g.head}
	if sha != "" {
		if have, err := g.commit(ctx, sha); err == nil {
			if in, err := g.contains(ctx, g.head, have); err != nil || in {
				return res, err // done before: nothing to ask origin for
			}
		} else if !isRefusal(err) {
			return nil, err
		}
	}
	tip, err := g.fetch(ctx, up)
	if err != nil {
		return nil, err
	}
	to := tip
	if sha != "" {
		if to, err = g.commit(ctx, sha); err == nil {
			var in bool
			if in, err = g.contains(ctx, tip, to); err == nil && !in {
				err = refuse(model.FSNotFound, "")
			}
		}
		if isRefusal(err) {
			return nil, gitRefuse(model.GitNoCommit, "the branch %s of origin has no commit %s", up, sha)
		} else if err != nil {
			return nil, err
		}
	}
	if in, err := g.contains(ctx, g.head, to); err != nil {
		return nil, err
	} else if in {
		return res, g.setRefs(ctx, g.head, up, tip)
	}
	if in, err := g.contains(ctx, to, g.head); err != nil {
		return nil, err
	} else if !in {
		return nil, gitRefuse(model.GitDiverged, "the branch has commits that origin's %s has not: it cannot just go forward", up)
	}
	if err := g.untouched(ctx); err != nil {
		return nil, err
	}
	paths, added, err := g.changed(ctx, g.head, to)
	if err != nil {
		return nil, err
	}
	if err := g.inTheWay(paths, added); err != nil {
		return nil, err
	}
	if err := g.noFilters(ctx, paths, to); err != nil {
		return nil, err
	}
	// From here on it is finished whoever stops waiting.
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), gitMergeTime)
	defer stop()
	if err := g.forward(ctx, to); err != nil {
		return nil, err
	}
	if err := g.setRefs(ctx, to, up, tip); err != nil {
		return nil, err // the journal stays: the files go back before the next pull
	}
	res.To, res.Updated = to, true
	return res, os.Remove(g.journal())
}

func isRefusal(err error) bool {
	var r *refusal
	return errors.As(err, &r) && r.code != model.GitTooLong
}

func (g *gitRepo) journal() string   { return filepath.Join(g.dir, gitJournal) }
func (g *gitRepo) index() string     { return filepath.Join(g.dir, "index") }
func (g *gitRepo) indexLock() string { return g.index() + ".lock" }

// checkWrites refuses when something the pull writes in the git directory is behind a link.
func (g *gitRepo) checkWrites(refs ...string) error {
	names := []string{g.index(), g.indexLock(), g.journal(), filepath.Join(g.dir, "HEAD"), filepath.Join(g.dir, "logs/HEAD"),
		filepath.Join(g.common, "packed-refs"), filepath.Join(g.common, "packed-refs.lock"), filepath.Join(g.objects, "pack")}
	for _, r := range refs {
		names = append(names, filepath.Join(g.common, r), filepath.Join(g.common, "logs", r), filepath.Join(g.common, r+".lock"))
	}
	for _, name := range names {
		for p := name; p != g.dir && p != g.common && p != g.objects && inside(g.root, p); p = filepath.Dir(p) {
			if fi, err := os.Lstat(p); err == nil && fi.Mode()&fs.ModeSymlink != 0 {
				return gitRefuse(model.GitUnsupported, "a part of the repository's git directory is a link: %s", g.inGit(p))
			}
		}
	}
	return nil
}

func (g *gitRepo) inGit(p string) string {
	if rel, err := filepath.Rel(g.root, p); err == nil {
		return rel
	}
	return filepath.Base(p)
}

// contains: is the commit c in the history of tip?
func (g *gitRepo) contains(ctx context.Context, tip, c string) (bool, error) {
	_, err := g.git(ctx, "merge-base", "--is-ancestor", c, tip)
	if isExit(err, 1) {
		return false, nil
	}
	return err == nil, err
}

// fetch gets origin's branch into the repository's objects and returns its commit. No ref is set.
func (g *gitRepo) fetch(ctx context.Context, branch string) (string, error) {
	origin := g.origin()
	u, err := url.Parse(origin)
	if origin == "" {
		return "", gitRefuse(model.GitNoUpstream, "the repository has no origin")
	}
	if err != nil || u.Scheme != "https" || u.Host == "" || strings.ContainsAny(origin, "\n\r\x00") {
		return "", gitRefuse(model.GitUnsupported, "origin is not an https address: only https is fetched from")
	}
	// The address may have a password in it: into the file, not among the arguments.
	f, err := os.OpenFile(filepath.Join(g.own, "config"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return "", err
	}
	_, err = fmt.Fprintf(f, "[remote \"origin\"]\n\turl = %s\n", gitQuote(origin))
	if err = errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	// What the server need not send again.
	have := map[string]string{"refs/heads/have": g.head}
	if have["refs/remotes/have"], err = g.ref(ctx, "refs/remotes/origin/"+branch); err != nil {
		return "", err
	}
	for name, sha := range have {
		if sha != "" {
			if _, err := g.git(ctx, "update-ref", name, sha); err != nil {
				return "", err
			}
		}
	}
	ctx, stop := context.WithTimeout(ctx, gitFetchTime)
	defer stop()
	_, _, err = g.exec(ctx, gitCall{env: gitNetwork(), args: []string{"fetch", "-q", "--no-tags", "--no-write-fetch-head", "--no-recurse-submodules",
		"origin", "+refs/heads/" + branch + ":refs/incoming/tip"}})
	var ge *gitError
	if errors.As(err, &ge) {
		if strings.Contains(ge.stderr, "couldn't find remote ref") {
			return "", gitRefuse(model.GitNoUpstream, "origin has no branch %s", branch)
		}
		return "", gitRefuse(model.GitFetchFailed, "%s", ge)
	} else if err != nil {
		return "", err
	}
	out, err := g.git(ctx, "rev-parse", "-q", "--verify", "refs/incoming/tip^{commit}")
	return strings.TrimSpace(string(out)), err
}

// gitNetwork is what git needs to reach origin: the pod's identity for the gateway, and a proxy.
func gitNetwork() (env []string) {
	for name, file := range map[string]string{"GIT_SSL_CERT": "tls.crt", "GIT_SSL_KEY": "tls.key", "GIT_SSL_CAINFO": "gateway-ca.crt"} {
		p := filepath.Join(certDir(), file)
		if fi, err := os.Stat(p); err == nil && fi.Size() > 0 {
			env = append(env, name+"="+p)
		}
	}
	for _, name := range []string{"HTTPS_PROXY", "https_proxy", "NO_PROXY", "no_proxy", "ALL_PROXY", "all_proxy"} {
		if v, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+v)
		}
	}
	return env
}

// untouched refuses when the working tree has changes, or git is in the middle of something.
func (g *gitRepo) untouched(ctx context.Context) error {
	for _, name := range []string{"MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply"} {
		if _, err := os.Lstat(filepath.Join(g.dir, name)); err == nil {
			return gitRefuse(model.GitLocalChanges, "a merge, rebase, cherry-pick or revert is not finished (%s)", name)
		}
	}
	if err := g.unlocked(); err != nil {
		return err
	}
	files, dirty, _, err := g.changes(ctx, "no", "--")
	if err != nil {
		return err
	}
	if dirty {
		return gitRefuse(model.GitLocalChanges, "there are changes that are not committed: %s", someOf(files))
	}
	return nil
}

func someOf(files []model.GitFile) string {
	var names []string
	for _, f := range files {
		if f.Status != "untracked" {
			names = append(names, f.Path)
		}
	}
	return someNames(names)
}

func someNames(names []string) string {
	if n := len(names); n > 5 {
		return strings.Join(names[:5], ", ") + fmt.Sprintf(" and %d more", n-5)
	}
	return strings.Join(names, ", ")
}

func (g *gitRepo) unlocked() error {
	if _, err := os.Lstat(g.indexLock()); err == nil {
		return gitRefuse(model.GitBusy, "another git command is at work in the repository (index.lock is there)")
	}
	return nil
}

// changed are the paths that differ between two commits, those the first has not in added.
func (g *gitRepo) changed(ctx context.Context, a, b string) (all []string, added map[string]bool, err error) {
	out, err := g.git(ctx, "diff-tree", "-r", "-z", "--name-status", "--no-renames", a, b)
	if err != nil {
		return nil, nil, err
	}
	added = map[string]bool{}
	fields := strings.Split(string(out), "\x00")
	for i := 0; i+1 < len(fields); i += 2 {
		all = append(all, fields[i+1])
		added[fields[i+1]] = fields[i] == "A"
	}
	return all, added, nil
}

func nul(names []string) *strings.Reader {
	if len(names) == 0 {
		return strings.NewReader("")
	}
	return strings.NewReader(strings.Join(names, "\x00") + "\x00")
}

// inTheWay refuses when there is something already where a new file goes, even with the same content.
// Git would refuse as well, but recover must be sure that such a file is the pull's own.
func (g *gitRepo) inTheWay(paths []string, added map[string]bool) error {
	var there []string
	for _, p := range paths {
		if fi, err := os.Lstat(filepath.Join(g.top, p)); added[p] && err == nil && !fi.IsDir() && !g.behindLink(p) {
			there = append(there, g.inWorkspace(p))
		}
	}
	if len(there) > 0 {
		return inWay(there)
	}
	return nil
}

func inWay(names []string) error {
	return gitRefuse(model.GitLocalChanges, "files that git does not have are in the way of incoming ones: %s", someNames(names))
}

// noFilters refuses when a file that would be written goes through a filter (git-lfs, git-crypt):
// that is a command of the repository's configuration, and without it the file would be wrong.
func (g *gitRepo) noFilters(ctx context.Context, paths []string, to string) error {
	incoming := "GIT_INDEX_FILE=" + filepath.Join(g.own, "incoming")
	if _, _, err := g.exec(ctx, gitCall{args: []string{"read-tree", to}, env: []string{incoming}}); err != nil {
		return err
	}
	for _, args := range [][]string{{"check-attr", "--cached", "-z", "--stdin", "filter"}, {"check-attr", "-z", "--stdin", "filter"}} {
		out, _, err := g.exec(ctx, gitCall{args: args, env: []string{incoming}, stdin: nul(paths)})
		if err != nil {
			return err
		}
		fields := strings.Split(string(out), "\x00")
		for i := 0; i+2 < len(fields); i += 3 {
			if v := fields[i+2]; v != "unspecified" && v != "unset" {
				return gitRefuse(model.GitFilters, "%s goes through the filter %q (.gitattributes), as files of git-lfs do. A filter is a command from the repository's settings; pulling here runs none, and without it the file would have the wrong content. Pull with git in the sandbox instead", g.inWorkspace(fields[i]), v)
			}
		}
	}
	return nil
}

// forward makes the working tree and the index those of the commit to. When git refuses, nothing was
// touched; when it fails on the way, the files are put back.
func (g *gitRepo) forward(ctx context.Context, to string) error {
	if err := writeSynced(g.journal(), g.head+" "+to+"\n"); err != nil {
		return err
	}
	// With the repository's own index, which git locks as any git does. --no-overwrite-ignore: an
	// ignored file in the way is somebody's too, and git would replace it silently.
	_, _, err := g.exec(ctx, gitCall{args: []string{"merge", "--ff-only", "--no-overwrite-ignore", "--no-autostash", "--no-verify-signatures", "--no-stat", "-q", to},
		env: []string{"GIT_INDEX_FILE=" + g.index(), "GIT_COMMITTER_NAME=agent-runner", "GIT_COMMITTER_EMAIL=agent-runner@localhost"}})
	if err == nil {
		return nil
	}
	var ge *gitError
	if errors.As(err, &ge) { // refusals, before the first file
		var refused error
		switch {
		case strings.Contains(ge.stderr, "index.lock"):
			refused = gitRefuse(model.GitBusy, "another git command is at work in the repository")
		case strings.Contains(ge.stderr, "would be overwritten"), strings.Contains(ge.stderr, "would lose untracked files"), strings.Contains(ge.stderr, "would be removed"):
			var names []string
			for line := range strings.Lines(ge.stderr) {
				if n, ok := strings.CutPrefix(line, "\t"); ok {
					names = append(names, g.inWorkspace(strings.TrimSpace(n)))
				}
			}
			refused = inWay(names)
		}
		if refused != nil {
			return errors.Join(refused, os.Remove(g.journal()))
		}
	}
	if back := g.recover(ctx); back != nil {
		return fmt.Errorf("%w (and the files are not put back yet: %w)", err, back)
	}
	return err
}

func writeSynced(name, content string) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(content)
	return errors.Join(err, f.Sync(), f.Close())
}

// setRefs moves the branch, if it is still where it was, and origin's branch as it was fetched.
func (g *gitRepo) setRefs(ctx context.Context, to, up, tip string) error {
	cmds := fmt.Sprintf("update refs/remotes/origin/%s\x00%s\x00\x00", up, tip)
	if to != g.head {
		cmds += fmt.Sprintf("update refs/heads/%s\x00%s\x00%s\x00", g.branch, to, g.head)
	}
	_, _, err := g.exec(ctx, gitCall{args: []string{"update-ref", "-m", "pull: Fast-forward", "-z", "--stdin"}, repo: true, stdin: strings.NewReader(cmds),
		env: []string{"GIT_COMMITTER_NAME=agent-runner", "GIT_COMMITTER_EMAIL=agent-runner@localhost"}})
	return err
}

// recover undoes a pull that was cut short: files it had changed get the content of the commit that
// is still checked out. Only what that pull wrote is touched: a file with any other content stops it.
func (g *gitRepo) recover(ctx context.Context) error {
	b, err := readSmall(g.journal(), 1<<10)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	drop := func() error { return os.Remove(g.journal()) }
	old, to, ok := strings.Cut(strings.TrimSpace(string(b)), " ")
	if !ok || !shaRe.MatchString(old) || !shaRe.MatchString(to) || old != g.head {
		return drop() // it was finished, or the branch has gone elsewhere since
	}
	// The lock of a git that was killed. Another git's is left alone as long as it may be alive.
	if fi, err := os.Lstat(g.indexLock()); err == nil {
		if fi.ModTime().After(runnerStart) && time.Since(fi.ModTime()) < gitLockAge {
			return g.unlocked()
		}
		if err := os.Remove(g.indexLock()); err != nil {
			return err
		}
	}
	own := filepath.Join(g.own, "index")
	if err := copyRegular(g.index(), own, gitMaxIndex); err != nil {
		return err
	}
	paths, added, err := g.changed(ctx, old, to)
	if err != nil {
		return err
	}
	// Staged: nothing but one of the two commits.
	tree, err := g.git(ctx, "write-tree")
	if err != nil {
		return gitRefuse(model.GitLocalChanges, "a pull was cut short, and the index has been changed since: %s", err)
	}
	trees, err := g.git(ctx, "rev-parse", old+"^{tree}", to+"^{tree}")
	if err != nil {
		return err
	}
	staged := slices.Index(strings.Fields(string(trees)), strings.TrimSpace(string(tree)))
	if staged < 0 {
		return gitRefuse(model.GitLocalChanges, "a pull was cut short, and other changes have been staged since")
	}
	notOld, err := g.differing(ctx, old)
	if err != nil {
		return err
	}
	notNew, err := g.differing(ctx, to)
	if err != nil {
		return err
	}
	var restore, remove, foreign []string
	for _, p := range paths {
		at := filepath.Join(g.top, p)
		fi, err := os.Lstat(at)
		gone := err != nil || fi.IsDir() || g.behindLink(p)
		switch {
		case !added[p] && !notOld[p]: // as it was
		case gone:
			if !added[p] {
				restore = append(restore, p)
			}
		case !notNew[p] || g.begins(ctx, to, p, at, fi):
			if added[p] {
				remove = append(remove, p)
			} else {
				restore = append(restore, p)
			}
		default:
			foreign = append(foreign, g.inWorkspace(p))
		}
	}
	if len(foreign) > 0 {
		return gitRefuse(model.GitLocalChanges, "a pull was cut short, and files it was changing have been changed since: %s. Commit or discard them", someNames(foreign))
	}
	for _, p := range remove {
		if err := os.Remove(filepath.Join(g.top, p)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		for d := filepath.Dir(p); d != "."; d = filepath.Dir(d) {
			if os.Remove(filepath.Join(g.top, d)) != nil {
				break // not empty
			}
		}
	}
	for _, p := range restore {
		// A directory the incoming commit has in a file's place, with something else in it by now.
		if fi, err := os.Lstat(filepath.Join(g.top, p)); err == nil && fi.IsDir() && os.Remove(filepath.Join(g.top, p)) != nil {
			return gitRefuse(model.GitLocalChanges, "a pull was cut short, and there are other files in %s now", g.inWorkspace(p))
		}
	}
	oldIndex := []string{"GIT_INDEX_FILE=" + g.indexOf(old)}
	if len(restore) > 0 {
		if _, _, err := g.exec(ctx, gitCall{args: []string{"checkout-index", "-f", "-q", "-z", "--stdin"}, env: oldIndex, stdin: nul(restore)}); err != nil {
			return err
		}
	}
	if staged == 1 || len(restore)+len(remove) > 0 {
		real := []string{"GIT_INDEX_FILE=" + g.index()}
		if _, _, err := g.exec(ctx, gitCall{args: []string{"read-tree", old}, env: real}); err != nil {
			return err
		}
		// Exit code 1: some other file is changed, which the pull finds out.
		if _, _, err := g.exec(ctx, gitCall{args: []string{"update-index", "-q", "--refresh"}, env: real}); err != nil && !isExit(err, 1) {
			return err
		}
	}
	// What this request looks at from here on.
	if err := copyRegular(g.index(), own, gitMaxIndex); err != nil {
		return err
	}
	return drop()
}

func (g *gitRepo) indexOf(commit string) string { return filepath.Join(g.own, "index-"+commit) }

// differing are the files of a commit that are not in the working tree as the commit has them.
func (g *gitRepo) differing(ctx context.Context, commit string) (map[string]bool, error) {
	env := []string{"GIT_INDEX_FILE=" + g.indexOf(commit)}
	if _, _, err := g.exec(ctx, gitCall{args: []string{"read-tree", commit}, env: env}); err != nil {
		return nil, err
	}
	if _, _, err := g.exec(ctx, gitCall{args: []string{"update-index", "-q", "--refresh"}, env: env}); err != nil && !isExit(err, 1) {
		return nil, err
	}
	out, _, err := g.exec(ctx, gitCall{args: []string{"diff-files", "--name-only", "-z", "--ignore-submodules=all"}, env: env})
	if err != nil {
		return nil, err
	}
	set := map[string]bool{}
	for p := range strings.SplitSeq(string(out), "\x00") {
		set[p] = true
	}
	return set, nil
}

// begins: the file at has the beginning of what the commit has as p, as one that was being written.
func (g *gitRepo) begins(ctx context.Context, commit, p, at string, fi fs.FileInfo) bool {
	if !fi.Mode().IsRegular() {
		return false
	}
	if fi.Size() == 0 {
		return true
	}
	want, cut, err := g.exec(ctx, gitCall{args: []string{"cat-file", "--filters", commit + ":" + p}, max: 256 << 20})
	if err != nil || cut || fi.Size() > int64(len(want)) {
		return false
	}
	have, err := os.ReadFile(at)
	return err == nil && bytes.HasPrefix(want, have)
}

// behindLink: a directory of p is a link, so what is at p is not the repository's.
func (g *gitRepo) behindLink(p string) bool {
	for d := filepath.Dir(p); d != "."; d = filepath.Dir(d) {
		if fi, err := os.Lstat(filepath.Join(g.top, d)); err == nil && fi.Mode()&fs.ModeSymlink != 0 {
			return true
		}
	}
	return false
}
