package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"testing"

	"agent-sandbox/internal/ca"
	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/registrar"
)

// After a sleep a service starts again: neither the woken sandbox nor its new pod has the state the
// former pod reported, and that pod's late report does not bring it back.
func TestAServiceAfterASleepIsStarting(t *testing.T) {
	p := newRound2Pod(t)
	api := p.s.platform.URL + "/v1/sandboxes/" + p.sb.ID
	preview := func() *model.Service {
		t.Helper()
		sb, err := p.s.orch.Get(t.Context(), p.sb.ID)
		if err != nil {
			t.Fatal(err)
		}
		s, err := p.s.orch.PreviewService(t.Context(), sb)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	call(t, "PUT", api+"/preview", "t0k", map[string]any{"port": 3000, "access": "link"}, nil)
	p.service(t, "PUT", "other", dev(3001), 201)
	if s := preview(); s != nil {
		t.Fatalf("a service on another port: %+v", s)
	}
	p.service(t, "PUT", "web", dev(3000), 201)
	list := p.runnerAsks(t, "", 200)
	running := model.ServiceReport{Revision: list.Services[1].Revision, State: model.ServiceRunning}
	p.runnerSays(t, "web", running, 204)
	if s := preview(); s == nil || s.Name != "web" || s.State != model.ServiceRunning {
		t.Fatalf("%+v", s)
	}
	call(t, "POST", api+"/sleep?force=true", "t0k", nil, nil)
	call(t, "POST", api+"/wake", "t0k", nil, nil)
	sb := waitRunning(t, p.s.platform.URL, "t0k", p.sb.ID)

	old := p.cert
	p.s.tokens["next"] = registrar.PodInfo{Name: sb.PodName, SandboxID: sb.ID, Slug: sb.Slug, Tenant: sb.Tenant}
	_, csr, _ := ca.NewCSR(sb.Slug)
	_, raw := call(t, "POST", p.s.gateway.URL+"/bootstrap", "next", registrar.BootstrapRequest{CSR: string(csr)}, nil)
	var boot registrar.BootstrapResponse
	_ = json.Unmarshal(raw, &boot)
	blk, _ := pem.Decode([]byte(boot.Cert))
	if blk == nil {
		t.Fatalf("bootstrap: %s", raw)
	}
	if s, _ := p.service(t, "GET", "web", nil, 200); s.State != model.ServiceStarting {
		t.Fatalf("the new pod has said nothing: %+v", s)
	}
	p.cert = old
	p.runnerSays(t, "web", running, 403) // the former pod's certificate is retired
	if s := preview(); s.State != model.ServiceStarting {
		t.Fatalf("%+v", s)
	}
	p.cert = map[string]string{identity.HeaderCertDER: base64.StdEncoding.EncodeToString(blk.Bytes)}
	p.runnerSays(t, "web", running, 204)
	if s := preview(); s.State != model.ServiceRunning {
		t.Fatalf("%+v", s)
	}
}
