package main

import (
	"sync"
	"time"

	"agent-sandbox/internal/harness"
)

// queuedPoll is how often a runner that knows of a queued run looks whether its own turn ended.
const queuedPoll = 2 * time.Second

// inputLog is which of a run's input events its harness took. The control plane gets the last one
// with the run's result: messages past it (sent after the conversation closed, or still waiting
// when the run ended) become the next run. And with every call about the run it gets the last one
// the harness certainly took: the pod may go away with no result.
type inputLog struct {
	mu   sync.Mutex
	ids  []int64 // the input events handed to the sink, in order
	sink inputSink
	// A stream-json harness reads its stdin when it likes: a message counts as taken once the
	// harness starts a turn after it was written (sawLine). sure is the last such one, idle that
	// the turn before is over.
	sure int64
	idle bool
}

// queuing is a sink that says how many of the messages sent the agent has not been given.
type queuing interface{ waiting() int }

// inputLog is the run's log; one is made for a run serveRuns did not start (a test).
func (c *client) inputLog(runID string) *inputLog {
	l, _ := c.inputs.LoadOrStore(runID, &inputLog{})
	return l.(*inputLog)
}

// send hands one message to the sink and records it, as one step for last. A write to the
// harness's stdin may block until it reads: that one is not waited for under the lock, which every
// call about the run takes (taken).
func (l *inputLog) send(w inputSink, id int64, text string) error {
	return l.sendMessage(w, promptMessage{id: id, text: text})
}

// sendMessage is send for a message that may ask for a model, which only an ACP conversation heeds.
func (l *inputLog) sendMessage(w inputSink, m promptMessage) error {
	if _, ok := w.(queuing); !ok {
		if err := w.Send(m.text); err != nil {
			return err
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		l.ids, l.sink = append(l.ids, m.id), w
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if q, ok := w.(*promptQueue); ok {
		if err := q.SendMessage(m); err != nil {
			return err
		}
	} else if err := w.Send(m.text); err != nil {
		return err
	}
	l.ids, l.sink = append(l.ids, m.id), w
	return nil
}

// last is the last input event the harness took, 0 when it took none. A sink that queues
// (promptQueue) hands messages over in order, so those still waiting are the last ones.
func (l *inputLog) last() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lastLocked()
}

// taken is the last input event the harness certainly took, 0 when there is none.
func (l *inputLog) taken() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.sink.(queuing); ok {
		return l.lastLocked()
	}
	return l.sure
}

// sawLine follows the output of a harness that reads its stdin.
func (l *inputLog) sawLine(line string) {
	end := harness.IsTurnEnd(line)
	l.mu.Lock()
	defer l.mu.Unlock()
	if end {
		l.idle = true
		return
	}
	if !l.idle {
		return
	}
	if role, _ := harness.ParseMessage(line); role != "" {
		l.idle = false
		if n := len(l.ids); n > 0 {
			l.sure = l.ids[n-1]
		}
	}
}

func (l *inputLog) lastLocked() int64 {
	n := len(l.ids)
	if q, ok := l.sink.(queuing); ok {
		n -= q.waiting()
	}
	if n <= 0 {
		return 0
	}
	return l.ids[n-1]
}
