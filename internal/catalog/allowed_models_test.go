package catalog

import (
	"errors"
	"testing"

	"agent-sandbox/internal/model"
)

func TestAllowedModelsAreChecked(t *testing.T) {
	s := newService()
	for name, c := range map[string]struct {
		spec string
		ok   bool
	}{
		"list":          {`{"name":"small","allowed":["big","vendor/model:1"]}`, true},
		"no-default":    {`{"allowed":["big"]}`, false},
		"twice":         {`{"name":"small","allowed":["big","big"]}`, false},
		"not-a-name":    {`{"name":"small","allowed":["a b"]}`, false},
		"empty-in-list": {`{"name":"small","allowed":[""]}`, false},
	} {
		_, err := s.Put(t.Context(), model.KindEnvironment, "acme", doc(t, name, `{"image":"stable","harness":{"command":"x"},"model":`+c.spec+`}`, nil), false, "alice")
		if (err == nil) != c.ok || !c.ok && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
