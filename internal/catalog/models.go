package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"agent-sandbox/internal/model"
	res "agent-sandbox/internal/resource"
	"agent-sandbox/internal/store"
)

// AllowedModels are the models that may be asked for in the sandbox besides its own: those the
// latest revision of its environment allows (a pinned reference included: a model taken off the list
// is off it everywhere). When that revision is of another harness, model or set of variables than the
// sandbox runs with, what it adds may not work here, but what it takes off is taken off: of the list
// the sandbox was created with, the models the revision still has. That list holds as it is when the
// environment is deleted. A failed read is an error, never the old list.
func (s *Service) AllowedModels(ctx context.Context, sb *model.Sandbox) ([]string, error) {
	l := sb.Launch
	if l == nil || sb.EnvironmentRef == "" {
		return allowedOf(l), nil
	}
	ref, err := res.ParseRef(sb.EnvironmentRef)
	if err != nil {
		return nil, fmt.Errorf("environment of sandbox %s: %v", sb.ID, err)
	}
	// The environment is named from the scope of the agent (see Resolve), which is the shared one
	// when the sandbox was created from a shared agent.
	scope := sb.Tenant
	if strings.HasPrefix(sb.AgentRef, res.SharedPrefix) {
		scope = ""
	}
	env, err := s.Store.GetItem(ctx, model.KindEnvironment, ref.Scope(scope), ref.Name, 0)
	if errors.Is(err, store.ErrNotFound) {
		return allowedOf(l), nil
	}
	if err != nil {
		return nil, fmt.Errorf("environment %s: %w", sb.EnvironmentRef, err)
	}
	var es EnvironmentSpec
	if err := json.Unmarshal(env.Spec, &es); err != nil {
		return nil, fmt.Errorf("environment %s: %w", sb.EnvironmentRef, err)
	}
	now := es.launch()
	if sameHarness(*l, now) {
		return now.AllowedModels, nil
	}
	var both []string
	for _, m := range l.AllowedModels {
		if m == now.Model || slices.Contains(now.AllowedModels, m) {
			both = append(both, m)
		}
	}
	return both, nil
}

func allowedOf(l *model.Launch) []string {
	if l == nil {
		return nil
	}
	return l.AllowedModels
}

// sameHarness says whether two launches run the same harness with the same settings, model and
// variables; every field counts but the ones that do not decide which models work.
func sameHarness(a, b model.Launch) bool {
	var out [2][]byte
	for i, l := range []model.Launch{a, b} {
		l.Image, l.AllowedModels, l.Instructions, l.MCPServers = "", nil, "", nil
		l.CPURequest, l.CPULimit, l.MemoryRequest, l.MemoryLimit, l.VolumeSize, l.RuntimeClass = "", "", "", "", "", ""
		out[i], _ = json.Marshal(l)
	}
	return bytes.Equal(out[0], out[1])
}
