package main

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
)

// The MCP servers of a run get addresses that name it: http://127.0.0.1:4480/run/<run>/https/<host>/…
// The bridge says the run to the gateway in runHeader, and the gateway, once it has checked that the
// run is this sandbox's and in progress, tells the server (X-Agent-Run, X-Agent-Chat). Whatever else
// calls through the bridge, a service of the sandbox for one, names no run.

const runHeader = "X-Sandbox-Run" // authz.HeaderRunClaim

var runIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// runMCPServers is raw (SANDBOX_MCP_SERVERS) with the addresses of the run's own.
func runMCPServers(raw, runID string) string {
	list, err := parseMCPServers(raw)
	if err != nil || len(list) == 0 || !runIDRe.MatchString(runID) {
		return raw // malformed: reported by who reads it
	}
	for i, s := range list {
		if rest, ok := strings.CutPrefix(gatewayBridgeURL(s.URL), "http://"+gatewayBridgeAddr+"/https/"); ok {
			list[i].URL = "http://" + gatewayBridgeAddr + "/run/" + runID + "/https/" + rest
		}
	}
	b, _ := json.Marshal(list)
	return string(b)
}

// runCalls takes the run off the path of a request to the bridge and puts it in runHeader, where
// nothing else gets.
func runCalls(bridge http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del(runHeader)
		if rest, ok := strings.CutPrefix(r.URL.EscapedPath(), "/run/"); ok {
			if id, _, _ := strings.Cut(rest, "/"); runIDRe.MatchString(id) {
				r.Header.Set(runHeader, id)
				http.StripPrefix("/run/"+id, bridge).ServeHTTP(w, r)
				return
			}
		}
		bridge.ServeHTTP(w, r)
	})
}
