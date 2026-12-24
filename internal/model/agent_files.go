package model

// AgentErasure is something of a deleted conversation that is still on the sandbox's volume and that
// the pod's runner is to erase. It is told to the runner only: no answer of the platform API has it.
type AgentErasure struct {
	ID   int64  `json:"id"`
	Kind string `json:"kind"`
	Name string `json:"name"` // the agent's session id, or the file's path in the workspace
}

const (
	EraseSession = "session"
	EraseFile    = "file"
)

// UploadsDir holds the files that came with messages.
const UploadsDir = "uploads/"
