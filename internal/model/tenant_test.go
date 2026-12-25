package model

import (
	"strings"
	"testing"
)

func TestCheckTenant(t *testing.T) {
	for _, ok := range []string{"acme", "u_7", "a.b", strings.Repeat("a1", 32), "0d8f4c1e-6f5b-4c55-9c86-0f1a2b3c4d5e", "auth0|abc", "me@example.com",
		"DOMAIN\\user", "a b", "компания", strings.Repeat("я", 127), strings.Repeat("a", MaxTenant)} {
		if err := CheckTenant(ok); err != nil {
			t.Errorf("%q: %v", ok, err)
		}
	}
	for _, bad := range []string{"", strings.Repeat("a", MaxTenant+1), strings.Repeat("я", 128), "a/b", "acme/", "../shared", "..", ".", "-", " acme", "acme ", "a\nb", "a\x00b", "a\u200bb", "a\xffb", "a\ufffdb"} {
		err := CheckTenant(bad)
		if err == nil {
			t.Errorf("%q is taken", bad)
		} else if len(bad) > 3 && strings.Contains(err.Error(), bad) {
			t.Errorf("the error repeats the tenant: %v", err)
		}
	}
}
