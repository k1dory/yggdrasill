package model

import "time"

// What a chat is doing (ChatState.State).
const (
	ChatWorking       = "working"        // the agent works on a message
	ChatWaitingPerson = "waiting_person" // the agent asked something and waits for the answer
	ChatQueued        = "queued"         // a message waits for its run
	ChatError         = "error"          // the last run failed, or its sandbox was lost
	ChatIdle          = "idle"
)

// ChatState is a chat in the list of a person's chats, across sandboxes.
type ChatState struct {
	SandboxID string `json:"sandbox_id"`
	ID        string `json:"id"`
	Title     string `json:"title"`
	State     string `json:"state"`
	// LastActivity is when a message last came, or a run of the chat started or ended.
	LastActivity time.Time `json:"last_activity"`
	// PendingRequest is the request the agent waits on (POST /requests/{request_id}).
	PendingRequest string   `json:"pending_request,omitempty"`
	LastRun        *ChatRun `json:"last_run,omitempty"`
	Waiting        int      `json:"waiting"` // messages the agent has not got yet
}

// ChatRun is the newest run of a chat.
type ChatRun struct {
	ID     string    `json:"id"`
	Status RunStatus `json:"status"`
}

// Settle derives the state. A run marked running in a sandbox that is not up has lost its runner:
// nobody works on it, and the reconciler or the next start fails it.
func (c *ChatState) Settle(sandbox SandboxStatus, running, queued bool) {
	up := sandbox == StatusRunning || sandbox == StatusStopping
	if !running || !up {
		c.PendingRequest = ""
	}
	switch {
	case running && !up:
		c.State = ChatError
	case c.PendingRequest != "":
		c.State = ChatWaitingPerson
	case running:
		c.State = ChatWorking
	case queued:
		c.State = ChatQueued
	case c.LastRun != nil && c.LastRun.Status == RunFailed:
		c.State = ChatError
	default:
		c.State = ChatIdle
	}
}
