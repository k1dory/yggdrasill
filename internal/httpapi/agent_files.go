package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
)

// agentErasures tells the runner what deleted conversations left on the volume.
func (g *Gateway) agentErasures(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	list, err := g.Orch.AgentErasures(r.Context(), id.SandboxID)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if list == nil {
		list = []model.AgentErasure{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"erasures": list})
}

// agentErased: the runner has erased one of them. Safe to repeat.
func (g *Gateway) agentErased(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	n, err := strconv.ParseInt(r.PathValue("erasure"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, errors.New("the erasure must be a number"))
		return
	}
	if err := g.Orch.Store.AgentErased(r.Context(), id.SandboxID, n); err != nil {
		writeOrchErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
