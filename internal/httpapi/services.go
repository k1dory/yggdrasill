package httpapi

import (
	"errors"
	"net/http"

	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// serviceRoutes: commands the runner keeps running in the sandbox beside the agent's runs.
//
//	PUT    /v1/sandboxes/{id}/services/{name}  declare or replace one
//	GET    /v1/sandboxes/{id}/services/{name}  its state and the end of its log
//	DELETE /v1/sandboxes/{id}/services/{name}  stop and forget it
//	GET    /v1/sandboxes/{id}/services         every one
//	ANY    /v1/sandboxes/{id}/services/{name}/proxy/{path}  a request to it (service_proxy.go)
//	GET    /v1/sandboxes/{id}/ports            what listens in the sandbox
func (p *Platform) serviceRoutes(mux *routeMux) {
	mux.HandleFunc("PUT /v1/sandboxes/{id}/services/{name}", p.auth(p.putService))
	mux.HandleFunc("GET /v1/sandboxes/{id}/services/{name}", p.auth(p.getService))
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/services/{name}", p.auth(p.deleteService))
	mux.HandleFunc("GET /v1/sandboxes/{id}/services", p.auth(p.listServices))
	p.serviceProxyRoutes(mux)
}

func writeServiceErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrPortTaken):
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: CodeServicePort}, err)
	case errors.Is(err, orchestrator.ErrNotRunning):
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: CodeNotRunning}, err)
	case errors.Is(err, orchestrator.ErrRunnerOutdated):
		writeErrWith(w, http.StatusConflict, ErrorBody{Code: CodeRunnerOutdated}, err)
	default:
		writeOrchErr(w, err)
	}
}

func (p *Platform) putService(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	var req struct {
		Command string `json:"command"`
		Workdir string `json:"workdir"`
		Port    int    `json:"port"`
		Private bool   `json:"private"`
	}
	if err := decodeJSON(w, r, &req); err != nil {
		writeBodyErr(w, err)
		return
	}
	s, created, err := p.Orch.PutService(r.Context(), sb, model.Service{Name: r.PathValue("name"), Command: req.Command, Workdir: req.Workdir, Port: req.Port, Private: req.Private})
	if err != nil {
		writeServiceErr(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, s)
}

func (p *Platform) getService(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	s, err := p.Orch.Service(r.Context(), sb, r.PathValue("name"))
	if err != nil {
		writeServiceErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, s)
}

func (p *Platform) listServices(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	all, err := p.Orch.Services(r.Context(), sb)
	if err != nil {
		writeServiceErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, all)
}

func (p *Platform) deleteService(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	if err := p.Orch.Store.DeleteService(r.Context(), sb.ID, r.PathValue("name")); err != nil {
		writeServiceErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// services is the runner's long poll for what it is to keep running (204: nothing changed).
func (g *Gateway) services(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	list, err := g.Orch.RunnerServices(r.Context(), id.SandboxID, id.Instance, r.URL.Query().Get("known"), waitParam(r))
	if err != nil && r.Context().Err() != nil {
		return
	}
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	if list == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (g *Gateway) serviceReport(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	var rep model.ServiceReport
	if err := decodeStrict(w, r, &rep, 1<<20); err != nil {
		writeBodyErr(w, err)
		return
	}
	if err := g.Orch.ReportService(r.Context(), id.SandboxID, r.PathValue("name"), id.Instance, rep); err != nil {
		writeOrchErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
