package main

import (
	"net"
	"reflect"
	"testing"

	"agent-sandbox/internal/model"
)

func TestPortsOfTheKernelsTable(t *testing.T) {
	got := portsIn(`  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid
   0: 00000000:0BB8 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000
   1: 0100007F:1538 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000
   2: 0100007F:1539 0100007F:9999 01 00000000:00000000 00:00000000 00000000  1000
   3: 00000000000000000000000000000000:0050 00000000000000000000000000000000:0000 0A
   4: 00000000000000000000000001000000:0051 00000000000000000000000000000000:0000 0A
   5: 0000000000000000FFFF00000100007F:0052 00000000000000000000000000000000:0000 0A
   6: B80D0120000000000000000001000000:0053 00000000000000000000000000000000:0000 0A
`)
	want := []model.Port{{Port: 3000, Address: "0.0.0.0", Public: true}, {Port: 5432, Address: "127.0.0.1"}, {Port: 80, Address: "::", Public: true},
		{Port: 81, Address: "::1"}, {Port: 82, Address: "127.0.0.1"}, {Port: 83, Address: "2001:db8::1", Public: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
}

func TestListeningPortsOfThisHost(t *testing.T) {
	near, err := net.Listen("tcp", "127.0.0.1:0")
	mustOK(t, err)
	defer near.Close()
	far, err := net.Listen("tcp4", "0.0.0.0:0")
	mustOK(t, err)
	defer far.Close()
	list, err := listeningPorts()
	mustOK(t, err)
	seen := map[int]model.Port{}
	for _, p := range list {
		if _, twice := seen[p.Port]; twice {
			t.Errorf("%d is listed twice", p.Port)
		}
		seen[p.Port] = p
	}
	n, f := near.Addr().(*net.TCPAddr).Port, far.Addr().(*net.TCPAddr).Port
	if seen[n] != (model.Port{Port: n, Address: "127.0.0.1"}) || seen[f] != (model.Port{Port: f, Address: "0.0.0.0", Public: true}) {
		t.Fatalf("%+v %+v", seen[n], seen[f])
	}
}
