package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// fakePodman records the commands of a volumes over a temporary directory.
func fakePodman(dir string, fail string) (*volumes, *[]string) {
	var calls []string
	v := newVolumes(dir)
	v.podman = func(_ context.Context, args ...string) error {
		calls = append(calls, strings.Join(args, " "))
		if args[0] == "volume" { // as podman does: a _data of its own unless there is one
			if err := os.MkdirAll(filepath.Join(dir, "volumes", args[len(args)-1], "_data"), 0o755); err != nil {
				return err
			}
		}
		if fail != "" && slices.Contains(args, fail) {
			return errors.New("refused")
		}
		return nil
	}
	return v, &calls
}

func TestNamedVolumesComeBackInANewPod(t *testing.T) {
	dir, ctx := t.TempDir(), context.Background()
	unnamed := strings.Repeat("ab", 32)
	v, _ := fakePodman(dir, "")
	if err := v.restore(ctx, true); err != nil {
		t.Fatal(err)
	}
	db := volume{Name: "p_db", Labels: map[string]string{"com.docker.compose.volume": "db", "com.docker.compose.project": "p"}, Options: map[string]string{"o": "bind"}}
	v.sync([]volume{
		db,
		{Name: "gone"}, {Name: "dropped"}, {Name: unnamed}, {Name: "../x"},
	})
	v.sync([]volume{db, {Name: "gone"}}) // dropped: docker volume rm
	for _, d := range []string{"p_db", "late", unnamed} {
		if err := os.MkdirAll(filepath.Join(dir, "volumes", d, "_data"), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	// p_db is as its container left it; late was caught by the pod's end while it stood aside.
	if err := os.Chmod(filepath.Join(dir, "volumes", "p_db", "_data"), 0o710); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "volumes", "late", "_aside", "kept"), 0o700); err != nil {
		t.Fatal(err)
	}

	v, calls := fakePodman(dir, "late") // one that fails does not keep the others
	if err := v.restore(ctx, true); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"volume create --ignore -- late",
		"volume create --ignore --label com.docker.compose.project=p --label com.docker.compose.volume=db --opt o=bind -- p_db",
		"unshare rm -rf -- " + filepath.Join(dir, "volumes", unnamed),
	}
	if !slices.Equal(*calls, want) {
		t.Errorf("podman was called with\n%s\nwant\n%s", strings.Join(*calls, "\n"), strings.Join(want, "\n"))
	}
	if st, err := os.Stat(filepath.Join(dir, "volumes", "p_db", "_data")); err != nil || st.Mode().Perm() != 0o710 {
		t.Errorf("the data directory is not the one the container left: %v %v", st, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "volumes", "late", "_data", "kept")); err != nil {
		t.Error(err)
	}
	recs, _ := filepath.Glob(filepath.Join(dir, "records", "*"))
	if len(recs) != 1 || filepath.Base(recs[0]) != "p_db.json" {
		t.Errorf("records: %v", recs)
	}
}

// After a restart of the sidecar alone its containers are still there, with their unnamed volumes.
func TestUnnamedVolumesStayInTheSamePod(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "volumes", strings.Repeat("0", 64)), 0o700); err != nil {
		t.Fatal(err)
	}
	v, calls := fakePodman(dir, "")
	if err := v.restore(context.Background(), false); err != nil || len(*calls) != 0 {
		t.Fatalf("%v, %v", err, *calls)
	}
}

// `docker compose down -v && docker compose up` can fit between two looks at the engine.
func TestAVolumeMadeAgainIsRecordedAgain(t *testing.T) {
	v, _ := fakePodman(t.TempDir(), "")
	if err := v.restore(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{"old", "new"} {
		v.sync([]volume{{Name: "db", Labels: map[string]string{"project": project}}})
		b, err := os.ReadFile(v.record("db"))
		if err != nil || !strings.Contains(string(b), project) {
			t.Errorf("record %s (%v), want the labels of the %s volume", b, err, project)
		}
	}
}
