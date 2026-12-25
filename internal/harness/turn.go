package harness

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
)

// Turn is which turn of its run an ACP line belongs to, and what the turn answers.
type Turn struct {
	N       int     `json:"n"`                 // the run's turns, from 1
	Task    bool    `json:"task,omitempty"`    // the run's own task
	Inputs  []int64 `json:"inputs,omitempty"`  // messages sent to the run: the ids of their input events
	Resumes string  `json:"resumes,omitempty"` // the run whose interrupted turn it goes on with
}

// TurnOf is the turn a line names, nil when it names none: it was written between two turns, by a
// harness that is not ACP, or by a runner of a release that does not say.
func TurnOf(line string) *Turn {
	if !strings.Contains(line, `"turn":{`) {
		return nil
	}
	var l struct {
		Type string `json:"type"`
		Turn *Turn  `json:"turn"`
	}
	if json.Unmarshal([]byte(line), &l) != nil || l.Turn == nil || l.Turn.N <= 0 || l.Type != "usage" && !strings.HasPrefix(l.Type, "acp.") {
		return nil
	}
	return l.Turn
}

// TurnOver reports whether the line ends a turn by itself: a turn that was cancelled was cut short.
func TurnOver(line string) bool {
	l, ok := parseACP(strings.TrimSpace(line))
	return ok && l.Type == ACPTurnEnd && l.StopReason != "cancelled"
}

// draftKeyRe is a draft's key that names its turn (DraftKey).
var draftKeyRe = regexp.MustCompile(`^[0-9a-f]{8}-t([0-9]{1,9})-[0-9]+$`)

// DraftKey is the key of the n-th message written by a conversation (prefix), in turn turn.
func DraftKey(prefix string, turn, n int) string {
	if turn == 0 {
		return prefix + "-" + strconv.Itoa(n)
	}
	return prefix + "-t" + strconv.Itoa(turn) + "-" + strconv.Itoa(n)
}

// DraftTurn is the turn the message with this key is written in, 0 when the key does not say.
func DraftTurn(key string) int {
	m := draftKeyRe.FindStringSubmatch(key)
	if m == nil {
		return 0
	}
	n, _ := strconv.Atoi(m[1])
	return n
}
