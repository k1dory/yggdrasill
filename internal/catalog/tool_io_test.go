package catalog

import (
	"errors"
	"testing"

	"agent-sandbox/internal/model"
)

func TestToolIOIsChecked(t *testing.T) {
	s := newService()
	for v, ok := range map[string]bool{"off": true, "input": true, "full": true, "all": false} {
		_, err := s.Put(t.Context(), model.KindEnvironment, "acme", doc(t, "tools-"+v, `{"image":"stable","harness":{"command":"x","input":"acp","tool_io":"`+v+`"}}`, nil), false, "alice")
		if (err == nil) != ok || !ok && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", v, err)
		}
	}
}
