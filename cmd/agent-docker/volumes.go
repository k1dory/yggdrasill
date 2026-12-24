package main

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Named volumes outlive the pod: their data lies on the workspace volume (volume_path in
// containers.conf), while images, layers and podman's own database go with the pod. A new engine
// would therefore not know the volumes it has data for: `docker compose down -v` would leave the
// data behind and an `external` volume would be missing. volumes keeps a record of each one next
// to the data and creates them again, labels and all, before the engine takes requests.
type volumes struct {
	data    string // <name>/_data, podman's
	records string // <name>.json
	podman  func(ctx context.Context, args ...string) error
	seen    map[string]volume // volumes the engine has, as recorded
}

type volume struct {
	Name    string
	Labels  map[string]string
	Options map[string]string
}

var (
	// An unnamed volume belongs to one container, and no container outlives the pod.
	unnamedVolume = regexp.MustCompile(`^[0-9a-f]{64}$`)
	volumeName    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
)

func newVolumes(dir string) *volumes {
	return &volumes{data: filepath.Join(dir, "volumes"), records: filepath.Join(dir, "records"), seen: map[string]volume{},
		podman: func(ctx context.Context, args ...string) error {
			c := exec.CommandContext(ctx, "podman", args...)
			c.Stdout, c.Stderr = nil, os.Stderr
			return c.Run()
		}}
}

func (v *volumes) record(name string) string { return filepath.Join(v.records, name+".json") }

// restore makes the engine know every volume that has data. A volume that cannot be restored is
// reported and left alone: it must not keep the sandbox from starting. newPod: no container of an
// earlier engine is left, as there is after a restart of the sidecar alone.
func (v *volumes) restore(ctx context.Context, newPod bool) error {
	for _, d := range []string{v.data, v.records} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	dirs, err := os.ReadDir(v.data)
	if err != nil {
		return err
	}
	have := map[string]bool{}
	var unnamed []string
	for _, d := range dirs {
		name := d.Name()
		if !d.IsDir() || !volumeName.MatchString(name) {
			continue
		}
		if unnamedVolume.MatchString(name) {
			unnamed = append(unnamed, filepath.Join(v.data, name))
			continue
		}
		have[name] = true
		var rec volume // without a record: a volume made just before the pod was killed
		if b, err := os.ReadFile(v.record(name)); err == nil {
			if err := json.Unmarshal(b, &rec); err != nil {
				log.Printf("volume %s: record: %v", name, err)
			}
		}
		if err := v.create(ctx, name, rec); err != nil {
			log.Printf("volume %s: not restored: %v", name, err)
		}
	}
	if newPod && len(unnamed) > 0 {
		// The files belong to the containers' users: only podman's user namespace can remove them.
		if err := v.podman(ctx, append([]string{"unshare", "rm", "-rf", "--"}, unnamed...)...); err != nil {
			log.Printf("unnamed volumes: %v", err)
		}
	}
	recs, err := os.ReadDir(v.records)
	if err != nil {
		return err
	}
	for _, r := range recs {
		if name, ok := strings.CutSuffix(r.Name(), ".json"); !ok || !have[name] {
			_ = os.Remove(filepath.Join(v.records, r.Name()))
		}
	}
	return nil
}

// create registers a volume over the data it has. podman gives the _data it finds to the
// container's root, and an image that runs as another user could then not open its own files: the
// data stands aside meanwhile, and what podman made in its place is empty.
func (v *volumes) create(ctx context.Context, name string, rec volume) error {
	data, aside := filepath.Join(v.data, name, "_data"), filepath.Join(v.data, name, "_aside")
	// Already aside: the pod ended in the middle of this once.
	if _, err := os.Lstat(aside); errors.Is(err, fs.ErrNotExist) {
		if err := os.Rename(data, aside); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	err := v.podman(ctx, createArgs(name, rec)...)
	if _, e := os.Lstat(aside); errors.Is(e, fs.ErrNotExist) {
		return err
	}
	// Remove takes an empty directory only.
	if e := os.Remove(data); e != nil && !errors.Is(e, fs.ErrNotExist) {
		return errors.Join(err, e)
	}
	return errors.Join(err, os.Rename(aside, data))
}

func createArgs(name string, rec volume) []string {
	args := []string{"volume", "create", "--ignore"}
	for _, k := range slices.Sorted(maps.Keys(rec.Labels)) {
		args = append(args, "--label", k+"="+rec.Labels[k])
	}
	for _, k := range slices.Sorted(maps.Keys(rec.Options)) {
		args = append(args, "--opt", k+"="+rec.Options[k])
	}
	return append(args, "--", name)
}

// run keeps the records in step with the engine.
func (v *volumes) run(ctx context.Context, api *healthChecks, every time.Duration) {
	for {
		var list struct{ Volumes []volume }
		if err := api.get(ctx, apiTimeout, "/volumes", &list); err == nil {
			v.sync(list.Volumes)
		}
		if !sleep(ctx, every) {
			return
		}
	}
}

func (v *volumes) sync(list []volume) {
	now := map[string]bool{}
	for _, vol := range list {
		if unnamedVolume.MatchString(vol.Name) || !volumeName.MatchString(vol.Name) {
			continue
		}
		now[vol.Name] = true
		// A volume's labels and options never change, but it can be removed and made again with
		// others between two looks.
		if old, ok := v.seen[vol.Name]; ok && maps.Equal(old.Labels, vol.Labels) && maps.Equal(old.Options, vol.Options) {
			continue
		}
		b, err := json.Marshal(vol)
		if err == nil {
			tmp := v.record(vol.Name) + ".tmp"
			if err = os.WriteFile(tmp, b, 0o600); err == nil {
				err = os.Rename(tmp, v.record(vol.Name))
			}
		}
		if err != nil {
			log.Printf("volume %s: record: %v", vol.Name, err)
			continue
		}
		v.seen[vol.Name] = vol
	}
	for name := range v.seen {
		if !now[name] {
			delete(v.seen, name)
			_ = os.Remove(v.record(name))
		}
	}
}
