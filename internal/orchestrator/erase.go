package orchestrator

import (
	"context"
	"fmt"
	"time"

	"agent-sandbox/internal/store"
	"agent-sandbox/internal/telemetry"
)

const (
	eraseBatch   = 1000            // events per transaction
	eraseWait    = 5 * time.Second // how long a request deletes; the reconciler does the rest
	erasePerPass = 10 * time.Second
)

// EraseChat deletes what was said in a chat, and the chat (drop) or only its content. What its runs
// cost stays. done: nothing is left; otherwise the reconciler goes on with it, and no reader is
// shown the rest under the chat.
func (o *Orchestrator) EraseChat(ctx context.Context, sandboxID, chat string, drop bool) (done bool, err error) {
	if chat == MainChat && drop {
		return false, fmt.Errorf("%w: the main chat cannot be deleted; DELETE /v1/sandboxes/{id}/chats/main/messages deletes what was said in it", ErrBadRequest)
	}
	key := chat
	if chat == MainChat {
		key = ""
	}
	e, err := o.Store.EraseChat(ctx, sandboxID, key, drop)
	if err != nil {
		return false, fmt.Errorf("chat %q: %w", chat, err)
	}
	o.publish(e)
	return o.eraseFor(ctx, store.Erasure{SandboxID: sandboxID, Chat: key}, eraseWait), nil
}

// DeleteAndErase is Delete that also deletes every conversation of the sandbox. The wish is kept
// with the sandbox, so a delete the cluster refused or a crash cut short ends the same way.
func (o *Orchestrator) DeleteAndErase(ctx context.Context, id string) (done bool, err error) {
	ctx, span := o.span(ctx, "Delete", sandboxAttr(id))
	if err := telemetry.End(span, o.deleteSandbox(ctx, id, true)); err != nil {
		return false, err
	}
	return o.eraseFor(ctx, store.Erasure{SandboxID: id, Chat: store.EveryChat}, eraseWait), nil
}

// EraseDeleted deletes every conversation of a sandbox that is gone already.
func (o *Orchestrator) EraseDeleted(ctx context.Context, id string) (done bool, err error) {
	e, err := o.Store.EraseDeletedSandbox(ctx, id)
	if err != nil {
		return false, err
	}
	o.publish(e)
	return o.eraseFor(ctx, store.Erasure{SandboxID: id, Chat: store.EveryChat}, eraseWait), nil
}

// eraseFor deletes the events of e for at most wait. The conversation is given up already: a
// failure here only leaves the rest to the reconciler.
func (o *Orchestrator) eraseFor(ctx context.Context, e store.Erasure, wait time.Duration) bool {
	for end := time.Now().Add(wait); time.Now().Before(end); {
		done, err := o.Store.EraseStep(ctx, e, eraseBatch)
		if err != nil {
			o.Log.Error("delete a conversation", "component", "events", "kind", "erase", "sandbox_id", e.SandboxID, "chat_id", e.Chat, "err", err)
			return false
		}
		if done {
			return true
		}
	}
	return false
}

// finishErasures goes on with the conversations whose deletion was cut short.
func (o *Orchestrator) finishErasures(ctx context.Context) {
	left, err := o.Store.PendingErasures(ctx, 100)
	if err != nil {
		o.Log.Error("list unfinished deletions", "component", "events", "kind", "erase", "err", err)
		return
	}
	end := time.Now().Add(erasePerPass)
	for _, e := range left {
		o.eraseFor(ctx, e, time.Until(end))
	}
}
