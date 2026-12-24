package harness

import (
	"path"
	"strings"
)

// The agents whose permissions one message can narrow: started right, each asks before it edits a
// file or runs a command, whatever the profile, the repository or its own state says. The runner sees
// to that (cmd/agent-runner, turn_permissions.go) and the image check tries it on the real agents.
//
// Not among them: OpenCode keeps "always allow" answers in its database, which a later deny does not
// undo; Hermes asks only about the commands it takes for dangerous.
const (
	AgentClaude = "claude-agent-acp"
	AgentCodex  = "codex-acp"
)

// PermissionAgent is the agent an "acp" harness command starts, "" when it is not one of those above
// or the command is more than the program and its arguments.
func PermissionAgent(command string) string {
	if strings.ContainsAny(command, "\n;&|<>()$`'\"\\#") {
		return ""
	}
	words := strings.Fields(command)
	if len(words) == 0 {
		return ""
	}
	switch p := path.Base(words[0]); p {
	case AgentClaude, AgentCodex:
		return p
	}
	return ""
}
