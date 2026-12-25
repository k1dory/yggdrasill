package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
)

// ErrTooLarge: part of a request is over its limit.
var ErrTooLarge = errors.New("too large")

const (
	maxTurnTools      = 64
	maxTurnAskTimeout = 3600 // seconds; the sandbox stays awake while a request waits
)

// permissionRank orders the modes from the widest.
var permissionRank = map[string]int{harness.PermissionsAllow: 0, harness.PermissionsAsk: 1, harness.PermissionsDeny: 2}

// harnessOf is the command and the permissions the sandbox's pod runs with, as the runtime builds
// them (see harnessInput).
func (o *Orchestrator) harnessOf(sb *model.Sandbox) (command, permissions string) {
	command, permissions = o.Cfg.DefaultHarnessCommand, o.Cfg.DefaultHarnessPermissions
	if l := sb.Launch; l != nil {
		if l.HarnessCommand != "" || l.HarnessInput != "" {
			command, permissions = l.HarnessCommand, l.HarnessPermissions
			if command == "" {
				command = o.Cfg.DefaultHarnessCommand
			}
		} else if l.HarnessPermissions != "" {
			permissions = l.HarnessPermissions
		}
	}
	if permissions == "" {
		permissions = harness.PermissionsAllow
	}
	return command, permissions
}

// CheckSettings says whether a message to the sandbox may have the settings.
func (o *Orchestrator) CheckSettings(sb *model.Sandbox, t *model.TurnSettings) error {
	_, err := o.turnSettings(sb, t)
	return err
}

// turnSettings is t as runs keep it: nil when it changes nothing. What the harness cannot be held to
// is refused here: a mode that is accepted stops what it says it stops.
func (o *Orchestrator) turnSettings(sb *model.Sandbox, t *model.TurnSettings) (*model.TurnSettings, error) {
	if t == nil {
		return nil, nil
	}
	out := model.TurnSettings{}
	command, profile := o.harnessOf(sb)
	acp := o.harnessInput(sb) == harness.InputACP
	if strings.TrimSpace(t.Instructions) != "" {
		switch {
		case len(t.Instructions) > model.MaxTurnInstructions:
			return nil, fmt.Errorf("%w: instructions: at most %d bytes", ErrTooLarge, model.MaxTurnInstructions)
		case !utf8.ValidString(t.Instructions) || strings.ContainsRune(t.Instructions, 0):
			return nil, fmt.Errorf("%w: instructions: not a text", ErrBadRequest)
		case acp && harness.PermissionAgent(command) != harness.AgentClaude || !acp && !strings.Contains(command, "claude"):
			// Codex and OpenCode write them into the conversation, where they stay; Hermes is not known not to.
			return nil, fmt.Errorf("%w: instructions: of the harnesses only Claude can take them for one message", ErrBadRequest)
		}
		out.Instructions = t.Instructions
	}
	p, err := turnPermissions(t.Permissions, profile)
	if err != nil {
		return nil, err
	}
	if p != nil {
		agent := ""
		if acp {
			agent = harness.PermissionAgent(command)
		}
		if agent == "" {
			return nil, fmt.Errorf("%w: permissions: the sandbox's harness cannot be held to other permissions than its profile's (only %s and %s can)", ErrBadRequest, harness.AgentClaude, harness.AgentCodex)
		}
		if agent != harness.AgentClaude && len(p.AllowTools)+len(p.DenyTools) > 0 {
			return nil, fmt.Errorf("%w: permissions: allow_tools and deny_tools work with %s only", ErrBadRequest, harness.AgentClaude)
		}
		out.Permissions = p
	}
	if out.Instructions == "" && out.Permissions == nil {
		return nil, nil
	}
	return &out, nil
}

// turnPermissions checks p against the profile's mode: nil when it changes nothing.
func turnPermissions(p *model.TurnPermissions, profile string) (*model.TurnPermissions, error) {
	if p == nil {
		return nil, nil
	}
	out := model.TurnPermissions{Mode: p.Mode, AskTimeout: p.AskTimeout}
	if out.Mode == "" {
		out.Mode = profile
	}
	rank, ok := permissionRank[out.Mode]
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: permissions: mode must be allow, ask or deny", ErrBadRequest)
	case rank < permissionRank[profile]:
		return nil, fmt.Errorf("%w: permissions: mode %s gives more than the sandbox's profile (%s)", ErrBadRequest, out.Mode, profile)
	case p.AskTimeout < 0 || p.AskTimeout > maxTurnAskTimeout:
		return nil, fmt.Errorf("%w: permissions: ask_timeout must be 1 to %d seconds", ErrBadRequest, maxTurnAskTimeout)
	case p.AskTimeout > 0 && out.Mode != harness.PermissionsAsk:
		return nil, fmt.Errorf("%w: permissions: ask_timeout is for mode ask", ErrBadRequest)
	}
	for _, l := range []struct {
		name string
		in   []string
		out  *[]string
	}{{"allow_tools", p.AllowTools, &out.AllowTools}, {"deny_tools", p.DenyTools, &out.DenyTools}} {
		if len(l.in) == 0 {
			continue
		}
		if len(l.in) > maxTurnTools {
			return nil, fmt.Errorf("%w: permissions: %s: at most %d tools", ErrBadRequest, l.name, maxTurnTools)
		}
		for _, t := range l.in {
			if _, ok := harness.ParseToolRule(t); !ok {
				return nil, fmt.Errorf("%w: permissions: %s: want a tool's name, or Edit(path) or Write(path) with a path relative to the agent's directory (** any path, * any name)", ErrBadRequest, l.name)
			}
		}
		names := slices.Clone(l.in)
		slices.Sort(names)
		*l.out = slices.Compact(names)
	}
	if out.Mode == harness.PermissionsAllow && len(out.AllowTools)+len(out.DenyTools) == 0 {
		return nil, nil
	}
	return &out, nil
}

// refuseSettings ends the queued run q when the pod's runner is of a release that would run it
// without its settings: the conversation says so.
func (o *Orchestrator) refuseSettings(ctx context.Context, q *model.Run) error {
	return o.refuseRun(ctx, q, func(_ *model.Run, ids []int64) harness.ACPLine {
		return harness.Undelivered(harness.Unprocessed, "The sandbox's runner is of a release that knows no instructions or permissions of a message: the message was not processed. Restart the sandbox on the current release.", ids)
	})
}

// nameChatFiles tells the runner that takes r which attachments its conversation has, when the agent
// is to ask before it acts: those it reads without asking. Not known: it asks about them too.
func (o *Orchestrator) nameChatFiles(ctx context.Context, r *model.Run) {
	sb, err := o.Store.GetSandbox(ctx, r.SandboxID)
	if err != nil || o.harnessInput(sb) != harness.InputACP {
		return
	}
	_, mode := o.harnessOf(sb)
	if r.Settings != nil && r.Settings.Permissions != nil {
		mode = r.Settings.Permissions.Mode
	}
	if mode != harness.PermissionsAllow {
		r.ChatFiles, _ = o.Store.ChatUploads(ctx, sb.ID, r.ChatID)
	}
}
