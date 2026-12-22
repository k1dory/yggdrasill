package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func edited(t *testing.T, name, doc string, args func(dir string) []string) map[string]any {
	t.Helper()
	dir := t.TempDir()
	f := filepath.Join(dir, name)
	if err := os.WriteFile(f, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := prepare(args(dir), "/priv/ca.crt"); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(f)
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	out["raw"] = string(raw)
	return out
}

// A container gets the pod's root as a read-only file outside its image and the variables that
// name it; one it sets itself stays; a number JSON's float would round survives.
func TestCreateGivesTheContainerThePodsRoot(t *testing.T) {
	const doc = `{"process":{"env":["PATH=/bin","PIP_CERT=/mine.crt"]},"mounts":[{"destination":"/sys","type":"sysfs","source":"sysfs","options":["nosuid","rw"]}],"linux":{"n":9007199254740993}}`
	for _, args := range [][]string{{"--root", "/x", "create", "--bundle", "DIR", "id"}, {"run", "--bundle=DIR", "id"}, {"create", "-b", "DIR", "id"}} {
		out := edited(t, "config.json", doc, func(dir string) []string {
			got := append([]string(nil), args...)
			for i := range got {
				got[i] = strings.ReplaceAll(got[i], "DIR", dir)
			}
			return got
		})
		raw := out["raw"].(string)
		for _, want := range []string{`"SSL_CERT_FILE=` + containerRoot, `"NODE_EXTRA_CA_CERTS=` + containerRoot, `"PIP_CERT=/mine.crt"`, `9007199254740993`} {
			if !strings.Contains(raw, want) {
				t.Errorf("%v: %s missing: %s", args, want, raw)
			}
		}
		if strings.Contains(raw, "PIP_CERT="+containerRoot) {
			t.Errorf("%v: the container's own PIP_CERT was replaced", args)
		}
		mounts := out["mounts"].([]any)
		if len(mounts) != 2 {
			t.Fatalf("%v: %d mounts, want the container's and the root", args, len(mounts))
		}
		root, _ := json.Marshal(mounts[1])
		if !strings.Contains(string(root), `"source":"/priv/ca.crt"`) || !strings.Contains(string(root), `"ro"`) {
			t.Errorf("%v: root mount %s", args, root)
		}
		// --privileged asks for a writable /sys, which the kernel refuses in this pod.
		if sys, _ := json.Marshal(mounts[0]); strings.Contains(string(sys), `"rw"`) || !strings.Contains(string(sys), `"ro"`) {
			t.Errorf("%v: sysfs mount %s", args, sys)
		}
	}
}

func TestExecGetsTheVariablesAndOtherCommandsNothing(t *testing.T) {
	const doc = `{"args":["sh"],"env":["A=1"]}`
	out := edited(t, "process.json", doc, func(dir string) []string {
		return []string{"exec", "--process", filepath.Join(dir, "process.json"), "id"}
	})
	if !strings.Contains(out["raw"].(string), "SSL_CERT_FILE="+containerRoot) {
		t.Errorf("exec: %s", out["raw"])
	}
	for _, args := range [][]string{{"start", "id"}, {"kill", "id", "KILL"}, {"state", "id"}, {"features"}, {"exec", "id", "sh"}} {
		if err := prepare(args, "/priv/ca.crt"); err != nil {
			t.Errorf("%v: %v", args, err)
		}
	}
}
