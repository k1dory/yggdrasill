package identity

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
)

// Whatever a tenant holds, a certificate gives back that tenant and no other: neither "acme/" nor
// "acme,x" may be read as acme.
func TestATenantComesBackAsItWas(t *testing.T) {
	for _, tenant := range []string{"acme", strings.Repeat("a1", 32), "auth0|abc", "компания", "me@example.com", "a b", "acme/", "acme/x", "/acme", "acme,x", "acme%2Fx", "acme?x", "acme#x", ".."} {
		id := Identity{Slug: "backend-dev", Instance: 42, SandboxID: "sb_1", Tenant: tenant}
		var parsed []*url.URL
		var written []string
		for _, u := range id.URIs() {
			p, err := url.Parse(u.String()) // as a certificate stores and a parser reads it
			if err != nil {
				t.Fatal(err)
			}
			parsed, written = append(parsed, p), append(written, u.String())
		}
		if got, err := FromURIs(parsed); err != nil || *got != id {
			t.Errorf("%q from a certificate: %+v %v", tenant, got, err)
		}
		r, _ := http.NewRequest("GET", "/", nil)
		r.Header.Set(HeaderSANs, strings.Join(written, ","))
		if got, err := FromRequest(r); err != nil || *got != id {
			t.Errorf("%q from the header: %+v %v", tenant, got, err)
		}
	}
	if got := (Identity{Slug: "s", Instance: 1, Tenant: "u_7"}).URIs()[1].String(); got != "spiffe://sandbox/tenant/u_7" {
		t.Errorf("an ordinary tenant is written differently: %s", got)
	}
}
