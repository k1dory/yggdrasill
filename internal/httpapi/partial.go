package httpapi

import (
	"errors"
	"net/http"
	"unicode/utf8"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/identity"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// partialBodyLimit holds harness.MaxDraft characters however JSON escapes them.
const partialBodyLimit = 1 << 20

// partial takes a piece of the message the run's agent is writing.
func (g *Gateway) partial(w http.ResponseWriter, r *http.Request, id *identity.Identity) {
	run, _, ok := g.runCall(w, r, id)
	if !ok {
		return
	}
	var d harness.Draft
	if err := decodeStrict(w, r, &d, partialBodyLimit); err != nil {
		writeBodyErr(w, err)
		return
	}
	switch {
	case d.MessageKey == "" || len(d.MessageKey) > 64:
		writeErr(w, http.StatusBadRequest, errors.New("message_key must have 1 to 64 characters"))
		return
	case d.Kind != harness.DraftMessage && d.Kind != harness.DraftThought:
		writeErr(w, http.StatusBadRequest, errors.New("kind must be message or thought"))
		return
	case d.Offset < 0 || d.Offset > harness.MaxDraft || d.Offset+utf8.RuneCountInString(d.Text) > harness.MaxDraft:
		writeErr(w, http.StatusBadRequest, errors.New("a draft has at most 65536 characters"))
		return
	}
	if err := g.Orch.PutPartial(r.Context(), run, d); err != nil {
		writeOrchErr(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// draftShown is how much of a draft one stream has sent.
type draftShown struct {
	model.MessagePartial
	sent int
}

// frames are what takes the client from what it has to the draft d (nil: there is none).
func (s *draftShown) frames(d *store.RunPartial) (out []model.MessagePartial) {
	if d == nil || d.Done {
		if s.MessageKey != "" {
			over := s.MessagePartial
			over.Offset, over.Text, over.Done = s.sent, "", true
			out = append(out, over)
			*s = draftShown{}
		}
		return out
	}
	if d.RunID != s.RunID || d.MessageKey != s.MessageKey {
		// The message before it may be finished and not in the log yet: that is not said here.
		*s = draftShown{}
	}
	text := []rune(d.Text)
	from := s.sent
	if len(text) < from {
		from = 0 // begun again
	}
	if len(text) == from {
		return out
	}
	s.MessagePartial = model.MessagePartial{RunID: d.RunID, MessageKey: d.MessageKey, Kind: d.Kind, Offset: from, Text: string(text[from:]), TurnN: harness.DraftTurn(d.MessageKey)}
	s.sent = len(text)
	return append(out, s.MessagePartial)
}
