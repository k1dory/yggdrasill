package main

import (
	"cmp"
	"encoding/hex"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"

	"agent-sandbox/internal/model"
)

// listeningPorts is what listens on TCP in the pod, one entry for each port.
func listeningPorts() ([]model.Port, error) {
	var out []model.Port
	for i, f := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		raw, err := os.ReadFile(f)
		if err != nil {
			if i > 0 && os.IsNotExist(err) {
				continue // a kernel without IPv6
			}
			return nil, err
		}
		out = append(out, portsIn(string(raw))...)
	}
	// The widest address first: it is the one of the port.
	slices.SortFunc(out, func(a, b model.Port) int {
		return cmp.Or(cmp.Compare(a.Port, b.Port), cmp.Compare(btoi(b.Public), btoi(a.Public)))
	})
	return slices.CompactFunc(out, func(a, b model.Port) bool { return a.Port == b.Port }), nil
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// portsIn reads /proc/net/tcp or tcp6: sl local_address rem_address st …; 0A is LISTEN, an address its
// words in host order.
func portsIn(table string) (out []model.Port) {
	for l := range strings.Lines(table) {
		c := strings.Fields(l)
		if len(c) < 4 || c[3] != "0A" {
			continue
		}
		addr, port, _ := strings.Cut(c[1], ":")
		n, err := strconv.ParseUint(port, 16, 16)
		b, err2 := hex.DecodeString(addr)
		if err != nil || err2 != nil || len(b)%4 != 0 {
			continue
		}
		for w := 0; w < len(b); w += 4 {
			slices.Reverse(b[w : w+4])
		}
		ip, ok := netip.AddrFromSlice(b)
		if !ok {
			continue
		}
		ip = ip.Unmap()
		out = append(out, model.Port{Port: int(n), Address: ip.String(), Public: !ip.IsLoopback()})
	}
	return out
}
