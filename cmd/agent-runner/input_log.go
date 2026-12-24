package main

import (
	"sync"
	"time"
)

// queuedPoll is how often a runner that knows of a queued run looks whether its own turn ended.
const queuedPoll = 2 * time.Second

// inputLog is which of a run's input events its harness took. The control plane gets the last one
// with the run's result: messages past it (sent after the conversation closed, or still waiting
// when the run ended) become the next run.
type inputLog struct {
	mu   sync.Mutex
	ids  []int64 // the input events handed to the sink, in order
	sink inputSink
}

// inputLog is the run's log; one is made for a run serveRuns did not start (a test).
func (c *client) inputLog(runID string) *inputLog {
	l, _ := c.inputs.LoadOrStore(runID, &inputLog{})
	return l.(*inputLog)
}

// send hands one message to the sink and records it, as one step for last.
func (l *inputLog) send(w inputSink, id int64, text string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := w.Send(text); err != nil {
		return err
	}
	l.ids, l.sink = append(l.ids, id), w
	return nil
}

// last is the last input event the harness took, 0 when it took none. A sink that queues
// (promptQueue) hands messages over in order, so those still waiting are the last ones.
func (l *inputLog) last() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.ids)
	if q, ok := l.sink.(interface{ waiting() int }); ok {
		n -= q.waiting()
	}
	if n <= 0 {
		return 0
	}
	return l.ids[n-1]
}
