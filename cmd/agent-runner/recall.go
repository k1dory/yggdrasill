package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"
)

// recallAnswerTime bounds telling the control plane once the run is over.
const recallAnswerTime = 5 * time.Second

// recall gives back the message of an input event, when its agent has not got it, and says which.
func (c *client) recall(ctx context.Context, runID string, l *inputLog, event string) {
	id, err := strconv.ParseInt(event, 10, 64)
	if err != nil {
		return
	}
	body, _ := json.Marshal(map[string]bool{"recalled": l.recall(ctx, id)})
	// The run may end now: its result must not come before this.
	actx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(recallAnswerTime, cancel) })()
	for {
		code, err := c.do(actx, http.MethodPost, fmt.Sprintf("/agent/runs/%s/input/%d", runID, id), body, nil)
		if err == nil || code >= 400 && code < 500 || !sleepCtx(actx, time.Second) {
			return
		}
	}
}

// recall takes the message back from the sink; false: the agent has it, or nobody can say.
func (l *inputLog) recall(ctx context.Context, id int64) bool {
	for {
		done, busy := l.tryRecall(id)
		if done || !busy || !sleepCtx(ctx, 50*time.Millisecond) {
			return done
		}
	}
}

func (l *inputLog) tryRecall(id int64) (done, busy bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	q, ok := l.sink.(*promptQueue)
	if !ok || !slices.Contains(l.ids, id) {
		return false, false
	}
	if done, busy = q.recall(id); done {
		l.ids = slices.DeleteFunc(l.ids, func(i int64) bool { return i == id })
	}
	return done, busy
}

// recall takes a waiting message out; busy: the turn in progress is being offered it.
func (q *promptQueue) recall(id int64) (done, busy bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	is := func(m promptMessage) bool { return m.id == id }
	n := len(q.queue) + len(q.steering)
	q.queue, q.steering = slices.DeleteFunc(q.queue, is), slices.DeleteFunc(q.steering, is)
	return len(q.queue)+len(q.steering) < n, q.steerHeld && q.steerID == id
}
