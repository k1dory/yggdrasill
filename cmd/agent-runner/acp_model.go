package main

import (
	"context"
	"os"

	acp "github.com/coder/acp-go-sdk"
	"github.com/k1dory/acpx"

	"agent-sandbox/internal/harness"
)

// modelSwitch puts the session on the model a message asks for, between two turns.
type modelSwitch struct {
	call   func() (context.Context, context.CancelFunc) // a deadline for one call to the agent
	conn   acpConn
	cl     *acpClient
	sid    acp.SessionId
	emit   func(string)
	notice func(string, ...any)
	now    string // what the last message asked for, "": the profile's model
}

// to makes requested ("" : the profile's) the session's model. false: the agent stays on the one it
// has; the conversation has been told, with the messages (event ids) that are not processed for it.
// The agent's own changes in between (a command, a fallback) are left alone: only a message that asks
// for another model than the one before it changes anything.
func (m *modelSwitch) to(requested string, messages []int64) bool {
	if requested == m.now {
		return true
	}
	name := requested
	if name == "" {
		name = os.Getenv("SANDBOX_MODEL")
	}
	cf, ok := m.conn.(acpx.Configurer)
	if !ok {
		m.emit(harness.ModelLine(name, "the agent takes no configuration", messages).String())
		return false
	}
	ctx, done := m.call()
	st, err := acpx.Configure(ctx, cf, m.sid, acpSessionState{Options: m.cl.sessionOptions()}, acpx.ModelSetting, name)
	done()
	if err != nil {
		m.emit(harness.ModelLine(name, err.Error(), messages).String())
		return false
	}
	m.now = requested
	m.cl.setOptions(st.Options)
	// Another model offers other reasoning levels: the profile's is selected again where it exists.
	st = configureACPSession(m.call, m.conn, m.sid, st, acpSettings{thoughtLevel: os.Getenv("HARNESS_THOUGHT_LEVEL")}, m.notice)
	m.cl.setOptions(st.Options)
	m.emit(harness.ModelLine(name, "", nil).String())
	return true
}

// setOptions keeps the session's configuration as the agent last stated it.
func (a *acpClient) setOptions(options []acp.SessionConfigOption) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.options = options
	if m := selectedModel(options); m != "" {
		a.model = m
	}
}

func (a *acpClient) sessionOptions() []acp.SessionConfigOption {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.options
}
