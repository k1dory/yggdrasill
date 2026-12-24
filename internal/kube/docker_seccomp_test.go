package kube

import (
	"encoding/json"
	"os"
	"slices"
	"testing"
)

type seccompArg struct {
	Index    int
	Value    uint64 // the mask, under SCMP_CMP_MASKED_EQ
	ValueTwo uint64
	Op       string
}

type seccompProfile struct {
	DefaultAction string
	Architectures []string
	Syscalls      []struct {
		Names  []string
		Action string
		Args   []seccompArg
	}
}

func (p *seccompProfile) allows(name string, args ...uint64) bool {
	for _, r := range p.Syscalls {
		if r.Action == "SCMP_ACT_ALLOW" && slices.Contains(r.Names, name) &&
			!slices.ContainsFunc(r.Args, func(a seccompArg) bool { return args[a.Index]&a.Value != a.ValueTwo }) {
			return true
		}
	}
	return false
}

// The engine sidecar's profile names what sockets are for, and compares as the kernel reads: the
// arguments are ints, so a rule looks at the low 32 bits and at nothing else.
func TestDockerSeccompProfile(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/helm/agent-sandbox/files/seccomp-docker.json")
	if err != nil {
		t.Fatal(err)
	}
	var p seccompProfile
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	if p.DefaultAction != "SCMP_ACT_ERRNO" {
		t.Errorf("default action %s", p.DefaultAction)
	}
	// A 32-bit architecture brings socketcall, whose arguments a filter cannot see.
	if want := []string{"SCMP_ARCH_AARCH64", "SCMP_ARCH_X86_64"}; !slices.Equal(p.Architectures, want) {
		t.Errorf("architectures %v, want %v", p.Architectures, want)
	}
	const word, below64 = 0xffffffff, 0xffffffc0
	args := map[string][]int{"socket": {0, 2}, "socketpair": {0}, "setsockopt": {1, 2}} // family and protocol; level and option
	for _, r := range p.Syscalls {
		if slices.Contains(r.Names, "socketcall") && r.Action == "SCMP_ACT_ALLOW" {
			t.Error("socketcall is allowed")
		}
		for name, indices := range args {
			if !slices.Contains(r.Names, name) {
				continue
			}
			if len(r.Args) == 0 || r.Args[0].Index != indices[0] {
				t.Errorf("%s: a rule that does not name its first subject: %+v", name, r.Args)
			}
			for i, a := range r.Args {
				option := name == "setsockopt" && a.Index == 2
				if a.Op != "SCMP_CMP_MASKED_EQ" || a.Value != word && !(option && a.Value == below64) || a.ValueTwo&^a.Value != 0 {
					t.Errorf("%s: not an exact comparison of the low 32 bits: %+v", name, a)
				}
				// runc makes alternatives of two conditions on one argument.
				if !slices.Contains(indices, a.Index) || i > 0 && a.Index == r.Args[i-1].Index {
					t.Errorf("%s: unexpected conditions: %+v", name, r.Args)
				}
			}
		}
	}
	for _, c := range []struct {
		what string
		want bool
		name string
		args []uint64
	}{
		{"unix", true, "socket", []uint64{1, 1, 0}},
		{"inet", true, "socket", []uint64{2, 1, 6}},
		{"inet6", true, "socket", []uint64{10, 2, 17}},
		{"netlink route: podman, netavark, pasta, crun, buildkit", true, "socket", []uint64{16, 3, 0}},
		{"netlink audit: useradd gives up without it", true, "socket", []uint64{16, 3, 9}},
		{"netlink netfilter", false, "socket", []uint64{16, 3, 12}},
		{"netlink xfrm", false, "socket", []uint64{16, 3, 6}},
		{"packet", false, "socket", []uint64{17, 3, 0}},
		{"alg", false, "socket", []uint64{38, 5, 0}},
		{"vsock", false, "socket", []uint64{40, 1, 0}},
		{"unix pair", true, "socketpair", []uint64{1, 1, 0}},
		{"SO_REUSEADDR", true, "setsockopt", []uint64{3, 1, 2}},
		{"TCP_NODELAY", true, "setsockopt", []uint64{3, 6, 1}},
		{"UDP_SEGMENT", true, "setsockopt", []uint64{3, 17, 103}},
		{"NETLINK_GET_STRICT_CHK", true, "setsockopt", []uint64{3, 270, 12}},
		{"IP_RECVERR", true, "setsockopt", []uint64{3, 0, 11}},
		{"IPV6_V6ONLY", true, "setsockopt", []uint64{3, 41, 26}},
		{"IPV6_TCLASS", true, "setsockopt", []uint64{3, 41, 67}},
		{"IPT_SO_SET_REPLACE", false, "setsockopt", []uint64{3, 0, 64}},
		{"IPT_SO_SET_ADD_COUNTERS", false, "setsockopt", []uint64{3, 0, 65}},
		{"ARPT_SO_SET_REPLACE", false, "setsockopt", []uint64{3, 0, 96}},
		{"EBT_SO_SET_ENTRIES", false, "setsockopt", []uint64{3, 0, 128}},
		{"IP6T_SO_SET_REPLACE", false, "setsockopt", []uint64{3, 41, 64}},
		{"IP6T_SO_SET_ADD_COUNTERS", false, "setsockopt", []uint64{3, 41, 65}},
		{"SOL_PACKET", false, "setsockopt", []uint64{3, 263, 5}},
	} {
		if got := p.allows(c.name, c.args...); got != c.want {
			t.Errorf("%s: %s%v allowed: %v, want %v", c.what, c.name, c.args, got, c.want)
		}
	}
}
