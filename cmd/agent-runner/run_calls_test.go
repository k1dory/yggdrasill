package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"agent-sandbox/internal/model"
)

// Only an address of a run's own names the run to the gateway: a call of a service does not, not even
// when it sends the header itself.
func TestTheBridgeNamesTheRunOfItsAddresses(t *testing.T) {
	gw := newTestGateway(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]string{r.Header.Get("X-Sandbox-Run"), r.Host, r.URL.EscapedPath(), r.URL.RawQuery})
	}), "mcp.example.test")
	gw.route(t)
	h, err := newGatewayBridge(gw.certDir)
	if err != nil {
		t.Fatal(err)
	}
	bridge := httptest.NewServer(h)
	defer bridge.Close()

	var servers []model.MCPServer
	raw := runMCPServers(`[{"name":"docs","url":"https://mcp.example.test/a%2Fb?x=1"}]`, "run_1")
	if err := json.Unmarshal([]byte(raw), &servers); err != nil || len(servers) != 1 {
		t.Fatalf("%s: %v", raw, err)
	}
	own, ok := strings.CutPrefix(servers[0].URL, "http://"+gatewayBridgeAddr)
	if !ok {
		t.Fatalf("the run's address: %s", raw)
	}
	for path, want := range map[string]string{own: "run_1", "/https/mcp.example.test/a%2Fb?x=1": ""} {
		r, _ := http.NewRequest(http.MethodGet, bridge.URL+path, nil)
		r.Header.Set("X-Sandbox-Run", "run_forged")
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		err = json.NewDecoder(resp.Body).Decode(&got)
		resp.Body.Close()
		if err != nil || got[0] != want || got[1] != "mcp.example.test" || got[2] != "/a%2Fb" || got[3] != "x=1" {
			t.Errorf("%s: %v %v, want the run %q", path, got, err, want)
		}
	}
	for _, path := range []string{"/run/", "/run/run_1", "/run/run_1/", "/run/a%20b/https/mcp.example.test/", "/run/run_1/run/run_2/https/mcp.example.test/", "/run//https/mcp.example.test/"} {
		resp, err := http.Get(bridge.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d", path, resp.StatusCode)
		}
	}
}

func TestMCPAddressesOfARun(t *testing.T) {
	const plain = `[{"name":"a","url":"http://localhost:1/x"}]`
	for raw, want := range map[string]string{"": "", "not json": "not json", "[]": "[]", plain: plain,
		`[{"name":"a","url":"https://h.example/mcp"}]`: `[{"name":"a","url":"http://127.0.0.1:4480/run/run_1/https/h.example/mcp"}]`} {
		if got := runMCPServers(raw, "run_1"); got != want {
			t.Errorf("%s: %s, want %s", raw, got, want)
		}
	}
	if got := runMCPServers(`[{"name":"a","url":"https://h/x"}]`, "a/b"); !strings.Contains(got, "https://h/x") {
		t.Errorf("an id that is no path segment: %s", got)
	}
	servers, _ := acpMCPServers(runMCPServers(`[{"name":"a","url":"https://h/x"}]`, "run_1"), true)
	if len(servers) != 1 || servers[0].Http.Url != "http://127.0.0.1:4480/run/run_1/https/h/x" {
		t.Errorf("servers of an ACP agent: %+v", servers)
	}
}
