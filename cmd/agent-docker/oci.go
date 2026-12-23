package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// runtimes maps the name this binary is started under to the OCI runtime behind it: podman and
// buildkitd are configured with the agent-* names.
var runtimes = map[string]string{
	"agent-crun":          "/usr/bin/crun",
	"agent-buildkit-runc": "/usr/local/bin/buildkit-runc",
}

// containerRoot is where a nested container finds the pod's root. /dev is a tmpfs the runtime
// makes for each container, so the file never shows up in an image layer or in `docker diff`.
const containerRoot = "/dev/.sandbox-ca.crt"

// trustEnv are the variables HTTP clients read their roots from. A container that sets one
// itself keeps its value.
var trustEnv = []string{"SSL_CERT_FILE", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "PIP_CERT", "NODE_EXTRA_CA_CERTS", "GIT_SSL_CAINFO", "CARGO_HTTP_CAINFO"}

// wrapRuntime gives the container or the exec'd process the pod's root, then becomes the real
// runtime. It returns only on failure.
func wrapRuntime(real string, args []string) error {
	if err := prepare(args, filepath.Join(layoutFromEnv().priv, "ca.crt")); err != nil {
		return err
	}
	return fmt.Errorf("%s: %w", real, syscall.Exec(real, append([]string{real}, args...), os.Environ()))
}

// prepare finds what this invocation starts: `create` and `run` name a bundle, `exec` may name a
// process file. Everything else (start, kill, state, delete, features) passes untouched.
func prepare(args []string, root string) error {
	value := func(long, short string) string {
		for i, a := range args {
			if v, ok := strings.CutPrefix(a, long+"="); ok {
				return v
			}
			if (a == long || a == short) && i+1 < len(args) {
				return args[i+1]
			}
		}
		return ""
	}
	for _, a := range args {
		switch a {
		case "create", "run":
			return editJSON(filepath.Join(value("--bundle", "-b"), "config.json"), func(spec map[string]any) {
				p, _ := spec["process"].(map[string]any)
				addTrust(p)
				mounts, _ := spec["mounts"].([]any)
				readOnlySysfs(mounts)
				spec["mounts"] = append(mounts, map[string]any{"destination": containerRoot, "type": "bind", "source": root,
					"options": []string{"bind", "ro", "nosuid", "nodev", "noexec"}})
			})
		case "exec":
			if f := value("--process", "-p"); f != "" {
				return editJSON(f, addTrust)
			}
			return nil
		}
	}
	return nil
}

// readOnlySysfs: the pod's own /sys is read-only, and the kernel refuses a nested mount that is
// less restricted. A --privileged container asks for a writable one; it gets what the others get.
func readOnlySysfs(mounts []any) {
	for _, m := range mounts {
		mount, _ := m.(map[string]any)
		if mount["type"] != "sysfs" {
			continue
		}
		options, _ := mount["options"].([]any)
		mount["options"] = append(slices.DeleteFunc(options, func(o any) bool { return o == "rw" || o == "ro" }), "ro")
	}
}

func addTrust(process map[string]any) {
	if process == nil {
		return
	}
	vars, _ := process["env"].([]any)
	set := map[string]bool{}
	for _, v := range vars {
		s, _ := v.(string)
		name, _, _ := strings.Cut(s, "=")
		set[name] = true
	}
	for _, name := range trustEnv {
		if !set[name] {
			vars = append(vars, name+"="+containerRoot)
		}
	}
	process["env"] = vars
}

// editJSON rewrites a file in place, keeping every field it does not know and numbers as written.
func editJSON(path string, edit func(map[string]any)) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	doc := map[string]any{}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	edit(doc)
	out, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	return os.WriteFile(path, out, 0o600)
}
