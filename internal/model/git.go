package model

// GitRequest is what a file operation FSGit asks of a repository in the workspace. FSRequest.Path is a
// file or a directory in it; ".": the checkout of the sandbox's repository.
type GitRequest struct {
	Do     string `json:"do"`               // GitDoStatus…
	Rev    string `json:"rev,omitempty"`    // content, diff: a commit; pull: the commit to get to
	Branch string `json:"branch,omitempty"` // pull: the branch that must be checked out
	Limit  int    `json:"limit,omitempty"`  // commits, history
}

const (
	GitDoStatus  = "status"
	GitDoCommits = "commits"
	GitDoHistory = "history"
	GitDoContent = "content"
	GitDoDiff    = "diff"
	GitDoPull    = "pull"
)

// Codes of an FSResult of FSGit, beside the others.
const (
	GitNoRepository  = "not_a_repository"
	GitUnsupported   = "unsupported_repository"
	GitLocalChanges  = "local_changes"
	GitDiverged      = "diverged"
	GitOtherBranch   = "other_branch"
	GitNoCommit      = "commit_not_found"
	GitNoUpstream    = "no_upstream"
	GitBusy          = "repository_busy"
	GitRunActive     = "run_active"
	GitFilters       = "filters_in_use"
	GitFetchFailed   = "fetch_failed"
	GitTooLong       = "timeout"
	GitMaxStatus     = 1000    // files of a status or a diff
	GitMaxDiff       = 1 << 20 // bytes of a diff
	GitMaxLog        = 200     // commits, versions
	GitDefaultLog    = 20
	GitDefaultLogOf1 = 40
)

// GitStatus is the state of a checkout. Paths are relative to /workspace, in every answer.
type GitStatus struct {
	Repo      string    `json:"repo"`
	Branch    *string   `json:"branch"`   // null: a detached HEAD
	Head      string    `json:"head"`     // "": no commit yet
	Upstream  string    `json:"upstream"` // origin/main; "": none
	Ahead     int       `json:"ahead"`    // against the upstream as it was last fetched
	Behind    int       `json:"behind"`
	Origin    string    `json:"origin"` // without user and password
	Dirty     bool      `json:"dirty"`  // a file git knows is changed; files it does not know do not count
	Files     []GitFile `json:"files"`
	Truncated bool      `json:"truncated"`
}

// GitFile is a changed file of a status or a diff.
type GitFile struct {
	Path     string `json:"path"`
	OldPath  string `json:"old_path,omitempty"` // renamed or copied from
	Status   string `json:"status"`             // modified | added | deleted | renamed | copied | type_changed | untracked | conflict
	Staged   bool   `json:"staged,omitempty"`   // status: the index has a change
	Unstaged bool   `json:"unstaged,omitempty"` // status: the working tree has one that the index has not
}

type GitCommit struct {
	SHA     string `json:"sha"`
	Tree    string `json:"tree"`
	TS      int64  `json:"ts"` // the author's date, Unix seconds
	Author  string `json:"author"`
	Subject string `json:"subject"`
	Pushed  bool   `json:"pushed"` // it is in origin's default branch as last fetched, or there is no origin
}

type GitCommits struct {
	Commits   []GitCommit `json:"commits"`
	Truncated bool        `json:"truncated"`
}

// GitVersion is a commit that changed a file, with the file's path in it.
type GitVersion struct {
	SHA     string `json:"sha"`
	TS      int64  `json:"ts"`
	Author  string `json:"author"`
	Subject string `json:"subject"`
	Path    string `json:"path"`
}

type GitHistory struct {
	Modified  bool         `json:"modified"` // the file differs from HEAD, or git does not know it
	Versions  []GitVersion `json:"versions"`
	Truncated bool         `json:"truncated"`
}

type GitDiff struct {
	Diff      string    `json:"diff"`      // unified; of a binary file only that it differs
	Truncated bool      `json:"truncated"` // of the diff or the files
	Files     []GitFile `json:"files"`
}

type GitPull struct {
	From    string `json:"from"`
	To      string `json:"to"`
	Updated bool   `json:"updated"`
}
