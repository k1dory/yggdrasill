package model

import (
	"reflect"
	"slices"
)

// MaxTurnInstructions is how long the instructions of one message may be, in bytes.
const MaxTurnInstructions = 32 << 10

// TurnSettings are what a message or a run adds to its profile: they hold for the run that carries
// it and never give the agent more than the profile does. All messages of a run have the same.
type TurnSettings struct {
	// Instructions follow the profile's in the agent's system prompt. No part of the conversation.
	Instructions string           `json:"instructions,omitempty"`
	Permissions  *TurnPermissions `json:"permissions,omitempty"`
}

// TurnPermissions narrow the profile's harness.permissions. Mode is always set once accepted.
type TurnPermissions struct {
	Mode string `json:"mode,omitempty"` // allow | ask | deny
	// AskTimeout is how many seconds a request waits for a person; 0: as the profile says.
	AskTimeout int `json:"ask_timeout,omitempty"`
	// AllowTools: the agent has no other tools (empty: all it has). DenyTools: it does not have these.
	AllowTools []string `json:"allow_tools,omitempty"`
	DenyTools  []string `json:"deny_tools,omitempty"`
}

// Same: a message with settings t may join a run with settings o.
func (t *TurnSettings) Same(o *TurnSettings) bool { return reflect.DeepEqual(t, o) }

// Clone is a copy that shares nothing with t.
func (t *TurnSettings) Clone() *TurnSettings {
	if t == nil {
		return nil
	}
	c := *t
	if t.Permissions != nil {
		p := *t.Permissions
		p.AllowTools, p.DenyTools = slices.Clone(p.AllowTools), slices.Clone(p.DenyTools)
		c.Permissions = &p
	}
	return &c
}
