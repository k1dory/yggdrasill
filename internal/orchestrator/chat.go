package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
	"encoding/json"
	"github.com/k1dory/acpx"
	"regexp"
)

// Delivery says how a message reached the agent.
const (
	DeliveredInput   = "input"   // handed to the run in progress (or queued for the run about to start)
	DeliveredResumed = "resumed" // a new run that continues the last conversation (harness resume)
	DeliveredNew     = "new"     // a new run: no conversation to continue
)

// Say sends the next message of the sandbox's conversation. A run in progress (or queued)
// receives it as input when its harness reads input in stream-json mode. A text-mode harness
// gets only its task on stdin: the message joins the task of a run still queued, or else becomes
// the next run, which continues the conversation once the running one finishes. Otherwise a new run continues the last finished run's harness session
// (the message is its prompt), or starts a fresh conversation when none exists. The run that
// carries the message is returned with how it was delivered.
func (o *Orchestrator) Say(ctx context.Context, sandboxID, text string) (run *model.Run, how string, err error) {
	return o.SayTo(ctx, sandboxID, text, To{})
}

// SayTo is Say to a chat of the sandbox and a model of those its profile allows. An ACP
// conversation changes the model between two turns; for another harness, or a runner that cannot, a
// message for another model than the run's becomes the next run. So does one for a chat whose run is
// in progress while another chat waits (othersWait), and one with other settings than the run has.
func (o *Orchestrator) SayTo(ctx context.Context, sandboxID, text string, to To) (run *model.Run, how string, err error) {
	run, how, _, err = o.Send(ctx, sandboxID, text, to)
	return run, how, err
}

// Send is SayTo that also returns the message's id ("": an attempt of a release without them).
func (o *Orchestrator) Send(ctx context.Context, sandboxID, text string, to To) (run *model.Run, how, id string, err error) {
	if strings.TrimSpace(text) == "" {
		return nil, "", "", fmt.Errorf("%w: text is required", ErrBadRequest)
	}
	if err := CheckClient(to.Client); err != nil {
		return nil, "", "", err
	}
	msg := &model.SentMessage{ID: idFor(ctx, "msg"), SandboxID: sandboxID, Client: to.Client, CreatedAt: time.Now()}
	// Choosing the run that carries the message and recording it happen under one lock per
	// sandbox, shared by every replica: two messages sent at once cannot both see "no run in
	// progress" and start two conversations. Waking the sandbox needs the tenant lock, so it
	// happens after this one is released: locks are a bounded resource shared by every caller.
	// Under a key a sandbox that sleeps is woken before the message is recorded, so a refusal of the
	// wake (ErrQuota) refuses a message that was never recorded: there is nothing to take back, and
	// the retry sends it. Without a key a failed wake refuses nothing: the message waits.
	wake, woken, asleepToo := false, false, keyedSeed(ctx) == ""
	deliver := func(ctx context.Context) error {
		return o.Store.WithTenantLock(ctx, conversationLock(sandboxID), func(ctx context.Context) error {
			// Under an Idempotency-Key, an earlier attempt's delivery is checked under this lock, so
			// a slow attempt that resumes after another delivered never delivers the text again.
			var said bool
			if run, how, wake, said, err = o.keyedSaid(ctx, sandboxID); err != nil || said {
				return err
			}
			msg.CreatedAt = time.Now() // under the lock: their order in a task is that of their times
			run, how, wake, err = o.say(ctx, sandboxID, text, to, msg, asleepToo)
			if errors.Is(err, store.ErrAlreadySaid) {
				run, how, wake, _, err = o.keyedSaid(ctx, sandboxID)
				return err
			}
			return err
		})
	}
	if err = deliver(ctx); errors.Is(err, errAsleep) {
		// The wake takes a while: a client that leaves meanwhile still sent its message.
		dctx, cancel := detached(ctx)
		defer cancel()
		for tries := 0; errors.Is(err, errAsleep) && tries < wakeTries; tries++ {
			woken = true
			if asleepToo, err = o.wakeFirst(dctx, sandboxID); err != nil {
				return nil, "", "", err
			}
			err = deliver(dctx)
		}
	}
	if errors.Is(err, errAsleep) {
		return nil, "", "", fmt.Errorf("%w: the sandbox was put to sleep again each time it was woken for the message", ErrBusy)
	}
	if err == nil && wake && !(woken && asleepToo) {
		// Under a key: recorded by an earlier attempt, or just before the sandbox was put to sleep.
		err = o.wakeKeyed(ctx, sandboxID, run.ID)
	}
	if err == nil && keyedSeed(ctx) != "" {
		if _, gerr := o.Store.GetMessage(ctx, sandboxID, msg.ID); errors.Is(gerr, store.ErrNotFound) {
			return run, how, "", nil // delivered by a replica of an older release
		} else if gerr != nil {
			return run, how, "", gerr
		}
	}
	return run, how, msg.ID, err
}

// say records the message. In a sandbox that sleeps only when asleepToo: errAsleep otherwise, once
// nothing else refuses the message.
func (o *Orchestrator) say(ctx context.Context, sandboxID, text string, to To, msg *model.SentMessage, asleepToo bool) (*model.Run, string, bool, error) {
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if err != nil {
		return nil, "", false, err
	}
	if sb.Status == model.StatusDeleting {
		return nil, "", false, fmt.Errorf("%w: sandbox is being deleted", ErrConflict)
	}
	requested, err := o.requestedModel(ctx, sb, to.Model)
	if err != nil {
		return nil, "", false, err
	}
	settings, err := o.turnSettings(sb, to.Settings)
	if err != nil {
		return nil, "", false, err
	}
	chat, err := o.ChatKey(ctx, sandboxID, to.Chat)
	if err != nil {
		return nil, "", false, err
	}
	msg.ChatID = chat
	if n, err := o.Store.WaitingMessages(ctx, sandboxID, chat); err != nil {
		return nil, "", false, err
	} else if n >= model.MaxWaitingMessages {
		return nil, "", false, fmt.Errorf("%w: %d messages of the chat wait for the agent", ErrQueueFull, n)
	}
	asleep := isAsleep(sb)
	if asleep && !asleepToo {
		return nil, "", false, errAsleep
	}
	runs, err := o.Store.ListRuns(ctx, sandboxID)
	if err != nil {
		return nil, "", false, err
	}
	var active, newest, last *model.Run
	for _, r := range runs {
		if r.ChatID != chat {
			continue // another conversation
		}
		switch r.Status {
		case model.RunRunning, model.RunQueued:
			if r.Status == model.RunRunning || active == nil {
				active = r
			}
			if newest == nil || r.CreatedAt.After(newest.CreatedAt) {
				newest = r
			}
		default:
			// The conversation to continue is the latest settled run whose harness session is
			// known (a run without one, e.g. cancelled before the harness spoke, has nothing to resume).
			if r.Session != "" && (last == nil || r.CreatedAt.After(last.CreatedAt)) {
				last = r
			}
		}
	}
	if active != nil && !o.streamsInput(sb) {
		// The runner has a run that resumes an interrupted one told to go on, not its task: what is
		// added to that would not be read.
		if newest.Status == model.RunQueued && newest.Mode != model.RunResume && newest.RequestedModel == requested && newest.Settings.Same(settings) {
			r, err := o.Store.AppendQueuedTask(ctx, newest.ID, "\n\n"+text, saidWith(ctx, newest.ID, to.Files), inTask(msg, text))
			if err == nil {
				o.Touch(ctx, sandboxID)
				return r, DeliveredInput, asleep, nil
			}
			if !errors.Is(err, store.ErrConflict) {
				return nil, "", false, err
			}
			// The runner has just claimed it: the message follows as the next run.
		}
		// The session of the run it continues is known once that run has spoken; NextRun
		// resolves it when this one starts.
		r, wake, err := o.enqueueMessage(ctx, sandboxID, inTask(msg, text), to.Files, &model.Run{Task: text, CreatedAt: newest.CreatedAt, ResumeOf: newest.ID, Session: newest.Session, Mode: model.RunMessage, ChatID: chat, RequestedModel: requested, Settings: settings})
		if err != nil {
			return nil, "", false, err
		}
		return r, DeliveredResumed, wake, nil
	}
	if active != nil {
		// Once the conversation was told to close, its runner takes no more messages: this one goes
		// to the next run, which the caller is told about.
		closing, err := o.closing(ctx, active)
		if err != nil {
			return nil, "", false, err
		}
		closing = closing || active.Status == model.RunRunning && othersWait(runs, chat)
		// A message that could not join the run in progress (closing, another model) is a run of its
		// own, and what is said after it comes after it.
		if newest.Status == model.RunQueued && (closing || newest.Mode == model.RunMessage) {
			active, closing = newest, false
		}
		if closing || !o.takes(sb, active, requested, settings) {
			r, wake, err := o.enqueueMessage(ctx, sandboxID, inTask(msg, text), to.Files, &model.Run{Task: text, CreatedAt: newest.CreatedAt, ResumeOf: newest.ID, Session: newest.Session, Mode: model.RunMessage, ChatID: chat, RequestedModel: requested, Settings: settings})
			if err != nil {
				return nil, "", false, err
			}
			return r, DeliveredResumed, wake, nil
		}
		if err := o.input(ctx, sandboxID, active.ID, text, &requested, saidWith(ctx, active.ID, to.Files), msg); err != nil {
			return nil, "", false, err
		}
		return active, DeliveredInput, asleep, nil
	}
	if last != nil {
		r, wake, err := o.enqueueMessage(ctx, sandboxID, inTask(msg, text), to.Files, &model.Run{Task: text, ResumeOf: last.ID, Session: last.Session, Mode: model.RunMessage, ChatID: chat, RequestedModel: requested, Settings: settings})
		if err != nil {
			return nil, "", false, err
		}
		return r, DeliveredResumed, wake, nil
	}
	r, wake, err := o.enqueueMessage(ctx, sandboxID, inTask(msg, text), to.Files, &model.Run{Task: text, ChatID: chat, RequestedModel: requested, Settings: settings})
	if err != nil {
		return nil, "", false, err
	}
	return r, DeliveredNew, wake, nil
}

// streamsInput says whether the sandbox's harness takes messages during a run (stream-json, or
// acp: the next prompt of the same session). Anything else is text mode, as the runner reads
// it: stdin carries the task and is closed.
func (o *Orchestrator) streamsInput(sb *model.Sandbox) bool {
	in := o.harnessInput(sb)
	return in == harness.InputStreamJSON || in == harness.InputACP
}

// harnessInput is the input mode the sandbox's pod runs with, as the runtime builds it: a
// profile that names its own harness brings its own input mode; otherwise the profile's input,
// or the deployment's default (kube.harness_input).
func (o *Orchestrator) harnessInput(sb *model.Sandbox) string {
	if l := sb.Launch; l != nil && (l.HarnessCommand != "" || l.HarnessInput != "") {
		return l.HarnessInput
	}
	return o.Cfg.DefaultHarnessInput
}

// Reply hands a person's answer to a request of the agent (an acp.request in the run's output)
// to the run that waits for it. The runner checks the answer against the request it holds and
// writes how the request was resolved (acp.request_resolved); a reply to a request no longer
// waiting is resolved as such there.
func (o *Orchestrator) Reply(ctx context.Context, sandboxID, runID string, reply acpx.Reply) (*model.Run, error) {
	if !requestIDRe.MatchString(reply.RequestID) {
		return nil, fmt.Errorf("%w: request_id must be a request id (req_…)", ErrBadRequest)
	}
	switch {
	case reply.OptionID != "" && reply.Action != "":
		return nil, fmt.Errorf("%w: give option_id (a permission) or action (a question), not both", ErrBadRequest)
	case reply.OptionID == "" && reply.Action == "":
		return nil, fmt.Errorf("%w: option_id or action is required", ErrBadRequest)
	case reply.Action != "" && reply.Action != acpx.ActionAccept && reply.Action != acpx.ActionDecline && reply.Action != acpx.ActionCancel:
		return nil, fmt.Errorf("%w: action must be accept, decline or cancel", ErrBadRequest)
	case len(reply.OptionID) > 256:
		return nil, fmt.Errorf("%w: option_id is too long", ErrBadRequest)
	}
	data, err := json.Marshal(reply)
	if err != nil || len(data) > maxReplyBytes {
		return nil, fmt.Errorf("%w: the reply exceeds %d bytes", ErrBadRequest, maxReplyBytes)
	}
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if o.harnessInput(sb) != harness.InputACP {
		return nil, fmt.Errorf("%w: the sandbox's harness asks nothing (input %q, not acp)", ErrConflict, o.harnessInput(sb))
	}
	// The answer goes to the run that asked (the request turn's run_id), never to another one
	// that happens to run now.
	if runID == "" {
		return nil, fmt.Errorf("%w: run_id is required: the run that asked (the request's run_id)", ErrBadRequest)
	}
	r, err := o.Store.GetRun(ctx, runID)
	if err != nil || r.SandboxID != sandboxID {
		return nil, fmt.Errorf("run %s: %w", runID, store.ErrNotFound)
	}
	if r.Status != model.RunRunning {
		return nil, fmt.Errorf("%w: run %s is %s: the request is no longer waiting", ErrConflict, runID, r.Status)
	}
	o.Touch(ctx, sandboxID)
	return r, o.emit(ctx, model.Event{SandboxID: sandboxID, RunID: r.ID, Type: model.EventReply, Data: string(data)})
}

// requestIDRe is what the runner names a request (acpx.Pending).
var requestIDRe = regexp.MustCompile(`^req_[0-9a-f]{16}$`)

// maxReplyBytes bounds a reply: a form's answers.
const maxReplyBytes = 64 << 10

// CloseRun asks the runner to close the harness's input: an open conversation ends, the run
// finishes when the harness exits. A queued run is cancelled instead (nothing to close). Under
// conversationLock: a message is recorded either before the close or knowing of it (say).
func (o *Orchestrator) CloseRun(ctx context.Context, sandboxID, runID string) (r *model.Run, err error) {
	err = o.Store.WithTenantLock(ctx, conversationLock(sandboxID), func(ctx context.Context) error {
		r, err = o.closeRun(ctx, sandboxID, runID)
		return err
	})
	return r, err
}

func (o *Orchestrator) closeRun(ctx context.Context, sandboxID, runID string) (*model.Run, error) {
	r, err := o.Store.GetRun(ctx, runID)
	if err != nil || r.SandboxID != sandboxID {
		return nil, store.ErrNotFound
	}
	switch r.Status {
	case model.RunQueued:
		return o.CancelRun(ctx, sandboxID, runID)
	case model.RunRunning:
		return r, o.emit(ctx, model.Event{SandboxID: sandboxID, RunID: runID, Type: model.EventRunClose})
	}
	return r, nil
}

// Messages renders the conversation after event id after: up to limit events are scanned
// (next is the id to continue from). raw also includes harness output lines that are not
// turns, as role log.
func (o *Orchestrator) Messages(ctx context.Context, sandboxID string, after int64, limit int, raw bool) (msgs []model.Message, next int64, err error) {
	return o.Conversation(ctx, sandboxID, after, limit, View{Raw: raw})
}

// View is what a reader of the conversation asked for beside its turns.
type View struct {
	Raw   bool // output lines that are not turns, as role log
	Tools bool // tool turns with their data, and the updates of tool calls (role tool_update)

	Chat *string // one chat ("": the main one); nil: every one

	toolIO string // the profile's harness.tool_io
}

// Conversation is Messages with a choice of view.
func (o *Orchestrator) Conversation(ctx context.Context, sandboxID string, after int64, limit int, v View) (msgs []model.Message, next int64, err error) {
	if v.Tools {
		sb, err := o.Store.GetSandbox(ctx, sandboxID)
		if err != nil {
			return nil, after, err
		}
		if sb.Launch != nil {
			v.toolIO = sb.Launch.HarnessToolIO
		}
	}
	if limit <= 0 {
		limit = 500
	}
	// Read before the page: a reader of one chat goes on from here once the page holds all of it,
	// not from the chat's last turn past the events of the others every time.
	var head int64
	if v.Chat != nil {
		if head, err = o.Store.LastSandboxEventID(ctx, sandboxID); err != nil {
			return nil, after, err
		}
	}
	evs, err := o.Store.QueryEvents(ctx, store.Filter{SandboxID: sandboxID, Chat: v.Chat, AfterID: after, Limit: limit,
		Types: model.ConversationEvents})
	if err != nil {
		return nil, after, err
	}
	runs := map[string]*model.Run{}
	turns := map[int64]*harness.Turn{}
	next = after
	for _, e := range evs {
		next = e.ID
		if m, ok := o.message(ctx, *e, runs, v); ok {
			msgs = append(msgs, m)
			if e.Type == model.EventRunOutput {
				if t := harness.TurnOf(e.Data); t != nil {
					turns[e.ID] = t
				}
			}
		}
	}
	if err := o.nameMessages(ctx, sandboxID, msgs); err != nil {
		return nil, after, err
	}
	if err := o.nameTurns(ctx, sandboxID, msgs, turns); err != nil {
		return nil, after, err
	}
	if len(evs) < limit {
		next = max(next, head)
	}
	if msgs == nil {
		msgs = []model.Message{}
	}
	return msgs, next, nil
}

// ToMessage converts one event of the stream into a conversation turn, if it is one.
func (o *Orchestrator) ToMessage(ctx context.Context, e model.Event, raw bool) (model.Message, bool) {
	return o.message(ctx, e, map[string]*model.Run{}, View{Raw: raw})
}

func (o *Orchestrator) message(ctx context.Context, e model.Event, runs map[string]*model.Run, v View) (model.Message, bool) {
	m := model.Message{ID: e.ID, RunID: e.RunID, ChatID: e.ChatID, At: e.At}
	switch e.Type {
	case model.EventRunQueued:
		r, ok := runs[e.RunID]
		if !ok {
			r, _ = o.Store.GetRun(ctx, e.RunID)
			runs[e.RunID] = r
		}
		if r == nil {
			return m, false
		}
		if r.Mode == model.RunResume {
			m.Role, m.Text = model.RoleSystem, "resumed after a rollout (continues run "+r.ResumeOf+")"
			return m, true
		}
		if r.ResumeOf != "" && (r.ID == undeliveredID(r.ResumeOf) || r.ID == alsoUndeliveredID(r.ResumeOf)) {
			// Its messages are in the conversation already, as the input events they came in as.
			m.Role, m.Text = model.RoleSystem, "run "+r.ResumeOf+" ended before the agent took the last message; it continues in this run"
			return m, true
		}
		m.Role, m.Text, m.Model = model.RoleUser, r.Task, r.RequestedModel
		return m, true
	case model.EventInput:
		m.Role, m.Text, m.Model = model.RoleUser, e.Data, e.Model
		return m, true
	case model.EventRunOutput:
		role, text := harness.ParseMessage(e.Data)
		if v.Tools && (role == "" || role == model.RoleTool) {
			if r, t, data := harness.ToolTurn(e.Data, v.toolIO); r != "" {
				m.Role, m.Text, m.Data = r, t, data
				return m, true
			}
		}
		if role == "" {
			if !v.Raw {
				return m, false
			}
			role, text = model.RoleLog, e.Data
		}
		m.Role, m.Text = role, text
		switch role {
		case model.RoleAssistant:
			m.MessageKey = harness.MessageKey(e.Data)
		case model.RoleRequest, model.RoleResolved, model.RoleCommands, model.RoleSystem:
			m.Data = json.RawMessage(e.Data)
		}
		return m, true
	case model.EventRunDone:
		m.Role, m.Text = model.RoleSystem, "run "+e.Data
		return m, true
	}
	return m, false
}
