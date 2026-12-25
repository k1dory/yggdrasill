package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"agent-sandbox/internal/identity"
)

func (p *Platform) getMessage(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	s, err := p.Orch.Message(r.Context(), r.PathValue("id"), r.PathValue("message_id"))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s)
}

// cancelMessage takes a message back before the agent gets it. A runner may hold it: it is asked, and
// 504 says that it did not answer in time.
func (p *Platform) cancelMessage(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	s, err := p.Orch.CancelMessage(r.Context(), r.PathValue("id"), r.PathValue("message_id"))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s)
}

// recallAnswer is the runner's word on a message it was asked for (the input event input.recall).
func (g *Gateway) recallAnswer(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	run, _, ok := g.runCall(w, r, id)
	if !ok {
		return
	}
	event, err := strconv.ParseInt(r.PathValue("event"), 10, 64)
	if err != nil || event < 1 {
		writeErr(w, http.StatusBadRequest, errors.New("the event must be the id of an input event"))
		return
	}
	var req struct {
		Recalled bool `json:"recalled"`
	}
	if err := decodeStrict(w, r, &req, smallBodyLimit); err != nil {
		writeBodyErr(w, err)
		return
	}
	if err := g.Orch.AnswerRecall(r.Context(), run, event, req.Recalled); err != nil {
		writeOrchErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
