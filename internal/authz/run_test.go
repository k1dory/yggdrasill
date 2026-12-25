package authz

import (
	"context"
	"errors"
	"testing"

	"agent-sandbox/internal/policy"
	"agent-sandbox/internal/secrets"
)

type fakeRuns struct{ err error }

func (f fakeRuns) ChatInProgress(_ context.Context, sandboxID, runID string) (string, error) {
	if sandboxID == "sb1" && runID == "run_1" {
		return "chat_1", f.err
	}
	return "", f.err
}

func TestTheRunOfACallIsTheGatewaysWord(t *testing.T) {
	pols := policy.FromPolicies(&policy.Policy{Slug: "s", Allow: []policy.Rule{
		{Host: "mcp.example.com", Paths: []string{"/**"}, Inject: map[string]string{"X-Agent-Run": "injected", "X-Agent-Chat": "injected"}}}})
	const san = "spiffe://sandbox/agent/s/1,spiffe://sandbox/tenant/u1,spiffe://sandbox/sandbox/"
	for _, c := range []struct {
		name, sandbox, claim string
		runs                 Runs
		run, chat            string
	}{
		{"in progress", "sb1", "run_1", fakeRuns{}, "run_1", "chat_1"},
		{"another sandbox's", "sb2", "run_1", fakeRuns{}, "", ""},
		{"none named", "sb1", "", fakeRuns{}, "", ""},
		{"unknown", "sb1", "run_2", fakeRuns{}, "", ""},
		{"the store fails", "sb1", "run_1", fakeRuns{errors.New("down")}, "", ""},
		{"not wired", "sb1", "run_1", nil, "", ""},
	} {
		h := &Handler{Policies: pols, Secrets: secrets.Static{}, Runs: c.runs}
		r := req(san+c.sandbox, "mcp.example.com", "POST", "/mcp")
		r.Header.Set("X-Agent-Run", "forged")
		if c.claim != "" {
			r.Header.Set(HeaderRunClaim, c.claim)
		}
		d := h.Decide(t.Context(), r, "mcp.example.com", "POST", "/mcp")
		if !d.Allowed() || d.Headers[HeaderRun] != c.run || d.Headers[HeaderChat] != c.chat {
			t.Errorf("%s: %+v", c.name, d)
		}
	}
}
