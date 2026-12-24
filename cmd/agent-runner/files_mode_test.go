package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"agent-sandbox/internal/model"
)

// A write leaves the permissions of a file that exists (a script stays executable, a private file
// private) and gives a new one those asked for, whatever the umask.
func TestAWriteKeepsThePermissionsOfAFile(t *testing.T) {
	old := syscall.Umask(0o027)
	defer syscall.Umask(old)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("new")) }))
	defer srv.Close()
	c := &client{base: srv.URL, http: srv.Client()}
	for _, tc := range []struct {
		name  string
		had   os.FileMode // 0: the file is new
		asked string
		want  os.FileMode
		said  string
	}{
		{"a script", 0o755, "0644", 0o755, "0755"},
		{"a private file", 0o600, "0644", 0o600, "0600"},
		{"a private file, another mode asked", 0o600, "0755", 0o600, "0600"},
		{"new", 0, "0644", 0o644, "0644"},
		{"a new script", 0, "755", 0o755, "0755"},
		{"a new private file", 0, "0600", 0o600, "0600"},
		{"asked by an older control plane", 0o755, "", 0o755, ""},
		{"new, asked by an older control plane", 0, "", 0o644, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			file := filepath.Join(root, "f")
			if tc.had != 0 {
				if err := os.WriteFile(file, []byte("old"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(file, tc.had); err != nil {
					t.Fatal(err)
				}
			}
			// What a write that was cut short left does not lend its permissions.
			if err := os.WriteFile(file+".agent-runner.tmp", []byte("cut"), 0o666); err != nil {
				t.Fatal(err)
			}
			res := c.serveFile(t.Context(), root, model.FSRequest{ID: "1", Op: model.FSWrite, Path: "f", Blob: "b", Mode: tc.asked})
			st, err := os.Stat(file)
			if err != nil || !res.OK {
				t.Fatalf("%+v %v", res, err)
			}
			if st.Mode().Perm() != tc.want || res.Mode != tc.said {
				t.Errorf("the file is %04o and said to be %q, want %04o and %q", st.Mode().Perm(), res.Mode, tc.want, tc.said)
			}
			if b, _ := os.ReadFile(file); string(b) != "new" {
				t.Errorf("content %q", b)
			}
			if left, _ := filepath.Glob(filepath.Join(root, "*")); len(left) != 1 {
				t.Errorf("left behind: %v", left)
			}
		})
	}
	for _, mode := range []string{"4755", "rwx", "888"} {
		root := t.TempDir()
		if res := c.serveFile(t.Context(), root, model.FSRequest{ID: "1", Op: model.FSWrite, Path: "f", Blob: "b", Mode: mode}); res.OK {
			t.Errorf("mode %s was taken: %+v", mode, res)
		}
	}
}
