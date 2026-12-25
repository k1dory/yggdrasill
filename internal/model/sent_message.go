package model

import "time"

// States of a message a person sent.
const (
	MessageWaiting   = "waiting"   // the agent has not got it: it can be cancelled
	MessageTaken     = "taken"     // the agent has it
	MessageCancelled = "cancelled" // the agent never got it, and will not
	MessageFailed    = "failed"    // its run ended before the agent confirmed it, or could not take it: it is not sent again

	// MessageRecalled is waiting to a client: the runner that holds the message is asked for it back.
	MessageRecalled = "recalled"
)

const (
	MaxClientLabel     = 2 << 10 // bytes of SentMessage.Client as JSON
	MaxWaitingMessages = 50      // of one chat
)

// SentMessage is one message of POST /messages: its id stays when it goes to another run.
type SentMessage struct {
	ID        string            `json:"message_id"`
	State     string            `json:"state"`
	RunID     string            `json:"run_id"` // the run that carries it now
	ChatID    string            `json:"chat_id,omitempty"`
	Client    map[string]string `json:"client,omitempty"` // the client's own label, never the agent's
	CreatedAt time.Time         `json:"created_at"`

	SandboxID string `json:"-"`
	EventID   int64  `json:"-"` // the input event it is to its run; 0: it is in the run's task
	TurnID    int64  `json:"-"` // the turn of the conversation that shows it; 0: that of another message
	Text      string `json:"-"` // while it waits in a task, and of one taken out of a task
}
