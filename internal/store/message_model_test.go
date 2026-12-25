package store

import (
	"reflect"
	"testing"
	"time"

	"agent-sandbox/internal/model"
)

// What a run and a message ask for, and the usage by model, in both stores.
func TestModelsOfRunsAndMessages(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		ctx := t.Context()
		first := round2Run(t, s, "mm")
		r := &model.Run{ID: first.ID + "-b", SandboxID: first.SandboxID, Tenant: first.Tenant, Slug: first.Slug, Task: "t",
			Status: model.RunQueued, CreatedAt: time.Now(), RequestedModel: "big"}
		if err := s.CreateRun(ctx, r); err != nil {
			t.Fatal(err)
		}
		if got, err := s.ClaimRun(ctx, r.ID, time.Now(), "", RunStamp{SwitchesModel: true}); err != nil || got.RequestedModel != "big" || !got.SwitchesModel {
			t.Fatalf("claimed %+v %v", got, err)
		}
		if err := s.AppendRunInput(ctx, &model.Event{SandboxID: r.SandboxID, RunID: r.ID, Type: model.EventInput, Data: "x", Model: "big"}, nil); err != nil {
			t.Fatal(err)
		}
		evs, err := s.QueryEvents(ctx, Filter{SandboxID: r.SandboxID, RunID: r.ID, Types: []string{model.EventInput}})
		if err != nil || len(evs) != 1 || evs[0].Model != "big" {
			t.Fatalf("event %+v %v", evs, err)
		}

		usage := func(want ...model.Usage) {
			t.Helper()
			got, err := s.GetRun(ctx, r.ID)
			if err != nil || len(got.UsageByModel) != len(want) || len(want) > 0 && !reflect.DeepEqual(got.UsageByModel, want) {
				t.Fatalf("usage by model %+v (%v), want %+v", got.UsageByModel, err, want)
			}
		}
		a, b := model.Usage{Model: "a", InputTokens: 10, CostUSD: 0.5}, model.Usage{Model: "b", InputTokens: 3, CostUSD: 0.25}
		if err := s.RecordRunUsage(ctx, r.ID, a, false); err != nil {
			t.Fatal(err)
		}
		usage() // one model: Usage says it all
		lines := round2Lines("1", "2")
		lines[0].Usage, lines[1].Usage = &b, &model.Usage{InputTokens: 1} // names no model: of the one before
		if _, err := s.AppendRunOutput(ctx, &OutputBatch{SandboxID: r.SandboxID, RunID: r.ID, Lines: lines}); err != nil {
			t.Fatal(err)
		}
		usage(a, model.Usage{Model: "b", InputTokens: 4, CostUSD: 0.25})
		if got, _ := s.GetRun(ctx, r.ID); got.Usage.InputTokens != 14 || got.Usage.CostUSD != 0.75 || got.Usage.Model != "b" {
			t.Fatalf("usage %+v", got.Usage)
		}
		if err := s.RecordRunUsage(ctx, r.ID, a, true); err != nil {
			t.Fatal(err)
		}
		usage() // a total replaces the parts too
	})
}
