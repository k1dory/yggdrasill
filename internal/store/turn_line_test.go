package store

import (
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// The last line of a run that names its turn, before a point of the stream: not one of another run or
// sandbox, nor a text that only talks of a turn.
func TestLastTurnLine(t *testing.T) {
	bothStores(t, func(t *testing.T, st Store) {
		one, two := `{"type":"acp.message","text":"a","turn":{"n":1,"task":true}}`, `{"type":"acp.turn_end","turn":{"n":2,"inputs":[3]}}`
		var ids []int64
		for _, e := range []model.Event{
			{SandboxID: "sb", RunID: "run", Type: model.EventRunOutput, Data: one},
			{SandboxID: "sb", RunID: "run", Type: model.EventRunOutput, Data: two},
			{SandboxID: "sb", RunID: "run", Type: model.EventRunOutput, Data: `{"type":"acp.message","text":"\"turn\":{\"n\":9}"}`},
			{SandboxID: "sb", RunID: "run", Type: model.EventInput, Data: two},
			{SandboxID: "sb", RunID: "other", Type: model.EventRunOutput, Data: one},
			{SandboxID: "sb2", RunID: "run", Type: model.EventRunOutput, Data: one},
		} {
			e.Tenant, e.Slug, e.At = "acme", "dev", time.Now()
			if err := st.AppendEvent(t.Context(), &e); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, e.ID)
		}
		for before, want := range map[int64]string{ids[5] + 1: two, ids[1]: one, ids[0]: ""} {
			if got, err := st.LastTurnLine(t.Context(), "sb", "run", before); err != nil || got != want {
				t.Fatalf("before %d: %q, %v; want %q", before, got, err, want)
			}
		}
	})
}
