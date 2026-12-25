package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"agent-sandbox/internal/harness"
)

// drafts is the text the agent is writing now, sent to the control plane as it grows, for a
// client that shows it (messages/stream?partial=true). It is a courtesy: nothing waits for it, and what is
// lost comes with the finished message, whose line carries the same key. nil keeps none.
type drafts struct {
	prefix string // sets this conversation's keys apart from those of the run's earlier attempts
	wake   chan struct{}

	mu   sync.Mutex
	turn int // the run's turn in progress
	n    int
	key  string // of the message being written, "" for none
	kind string
	text []rune
}

// draftInterval is the least time between two sends, draftRetry after one that failed. The control
// plane writes the whole draft each time, so a long one goes less often: at most draftRate
// characters are written per second, which is a send every 4 s at MaxDraft.
const (
	draftInterval = 250 * time.Millisecond
	draftRetry    = 2 * time.Second
	draftRate     = 16000
)

func newDrafts() *drafts {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &drafts{prefix: hex.EncodeToString(b), wake: make(chan struct{}, 1)}
}

// add appends a chunk; the first one begins a message.
func (d *drafts) add(kind, chunk string) {
	if d == nil || chunk == "" {
		return
	}
	d.mu.Lock()
	if d.key == "" {
		d.n++
		d.key, d.kind = harness.DraftKey(d.prefix, d.turn, d.n), kind
	}
	if room := harness.MaxDraft - len(d.text); room > 0 {
		r := []rune(chunk)
		d.text = append(d.text, r[:min(room, len(r))]...)
	}
	d.mu.Unlock()
	d.nudge()
}

// inTurn says which turn the messages from here on are written in.
func (d *drafts) inTurn(n int) {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.turn = n
	d.mu.Unlock()
}

func (d *drafts) nudge() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// end closes the message being written and returns its key, for the finished line.
func (d *drafts) end() string {
	if d == nil {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	key := d.key
	d.key, d.text = "", nil
	return key
}

// since is what is to be sent after the first sent characters of the message key.
func (d *drafts) since(key string, sent int) (harness.Draft, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.key != key {
		sent = 0
	}
	if d.key == "" || len(d.text) <= sent || strings.TrimSpace(string(d.text)) == "" {
		return harness.Draft{}, false
	}
	return harness.Draft{MessageKey: d.key, Kind: d.kind, Offset: sent, Text: string(d.text[sent:])}, true
}

func draftPause(length int) time.Duration {
	return max(draftInterval, time.Duration(length)*time.Second/draftRate)
}

// send posts the draft as it grows until ctx ends or the control plane does not know the call (an
// older release).
func (d *drafts) send(ctx context.Context, c *client, runID string) {
	key, sent := "", 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.wake:
		}
		pause := draftInterval
		if p, ok := d.since(key, sent); ok {
			body, _ := json.Marshal(p)
			pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			code, err := c.do(pctx, "POST", "/agent/runs/"+runID+"/partial", body, nil)
			cancel()
			switch {
			case err == nil:
				key, sent = p.MessageKey, p.Offset+len([]rune(p.Text))
				pause = draftPause(sent)
			case code == http.StatusConflict:
				// The control plane has lost the beginning: all of it again.
				key, sent = "", 0
				if p.Offset == 0 {
					pause = draftRetry
				}
				d.nudge()
			case code >= 400 && code < 500 && code != http.StatusTooManyRequests && code != http.StatusRequestTimeout:
				return
			default:
				pause = draftRetry
				d.nudge()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
	}
}
