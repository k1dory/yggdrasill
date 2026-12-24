package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// removeHomeFirst removes a test's home before t.TempDir does, trying more than once. The home of
// a run that went through the runner has no writer left: the ENOTEMPTY ("directory not empty")
// seen there is explained by processes found to outlive the run (Hermes's gateway in a session of
// its own, Claude Code still ending after SIGTERM), which endGroup now waits for. PR #33 saw it
// after stopAdapter with only zombies left; that one is not explained, so the retries stay, and
// what a failed pass logs — the error and the entries still present — is the evidence for it.
// Registered right after t.TempDir, so it runs before TempDir's own removal (cleanups run last-in
// first-out).
func removeHomeFirst(t *testing.T, home string) {
	t.Helper()
	const tries = 5
	for i := 1; i <= tries; i++ {
		err := os.RemoveAll(home)
		if err == nil {
			if i > 1 {
				t.Logf("the home was removed on pass %d", i)
			}
			return
		}
		var left []string
		_ = filepath.WalkDir(home, func(p string, d os.DirEntry, _ error) error {
			if p != home && len(left) < 20 {
				left = append(left, p[len(home):])
			}
			return nil
		})
		t.Logf("removing the home, pass %d: %v; still there (up to 20): %q", i, err, left)
		time.Sleep(50 * time.Millisecond)
	}
}
