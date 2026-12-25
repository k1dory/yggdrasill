package authz

import (
	"context"
	"log/slog"
	"net/http"

	"agent-sandbox/internal/identity"
)

const (
	// HeaderRun and HeaderChat tell the upstream which run and chat a call of the agent belongs to.
	// Only the gateway sets them, and only when it knows; a call without them is of no known run.
	HeaderRun  = "X-Agent-Run"
	HeaderChat = "X-Agent-Chat"
	// HeaderRunClaim is the run the pod's runner says a call is of (cmd/agent-runner, run_calls.go). It
	// does not leave the gateway.
	HeaderRunClaim = "X-Sandbox-Run"
)

// Runs knows the chat of a run in progress; "": the sandbox has no such run.
type Runs interface {
	ChatInProgress(ctx context.Context, sandboxID, runID string) (string, error)
}

// setRun puts the run and the chat of the request into headers, or takes out what else claims to be
// them. The certificate says which sandbox calls, so a claim can be wrong only about which of the
// sandbox's own runs in progress it is.
func (h *Handler) setRun(ctx context.Context, r *http.Request, id *identity.Identity, headers map[string]string) {
	delete(headers, HeaderRun)
	delete(headers, HeaderChat)
	claim := r.Header.Get(HeaderRunClaim)
	if claim == "" || h.Runs == nil || id.SandboxID == "" {
		return
	}
	chat, err := h.Runs.ChatInProgress(ctx, id.SandboxID, claim)
	if err != nil {
		log := h.Audit
		if log == nil {
			log = slog.Default()
		}
		log.Warn("the run of a call is not known: it goes without", "component", "gateway", "kind", "run_of_call", "sandbox_id", id.SandboxID, "err", err)
		return
	}
	if chat != "" {
		headers[HeaderRun], headers[HeaderChat] = claim, chat
	}
}
