package harness

import "strings"

// Draft is a piece of the message an agent is writing, as the runner sends it
// (POST /agent/runs/{run}/partial): Text continues the message MessageKey after its first Offset
// characters (Unicode code points).
type Draft struct {
	MessageKey string `json:"message_key"`
	Kind       string `json:"kind"`
	Offset     int    `json:"offset"`
	Text       string `json:"text"`
}

// Kinds of a draft.
const (
	DraftMessage = "message"
	DraftThought = "thought"
)

// MaxDraft is how many characters of a message are shown while it is written; the rest comes with
// the finished message.
const MaxDraft = 64 << 10

// MessageKey is the key of the message an output line finishes, "" when it finishes none (or a
// runner that sends no drafts wrote it).
func MessageKey(line string) string {
	if !strings.Contains(line, `"message_key"`) {
		return ""
	}
	if l, ok := parseACP(strings.TrimSpace(line)); ok && (l.Type == ACPMessage || l.Type == ACPThought) {
		return l.MessageKey
	}
	return ""
}
