package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// MainChat names the conversation every sandbox has: the one of the runs and messages that name no
// chat. It has no record, and runs and events of it carry no chat id.
const MainChat = "main"

const (
	maxChats     = 1000 // per sandbox, the main one aside
	maxChatTitle = 200  // characters
)

// To says where a message or a run goes: the zero value is the main chat on the profile's model.
type To struct {
	Chat  string // a chat of the sandbox; "" or MainChat: the main one
	Model string // one of Models; "": the profile's own
	// Settings narrow the profile for the message; nil: the profile as it is.
	Settings *model.TurnSettings
	// Files are the attachments written for the message: a repeated keyed request answers with them.
	Files []string
	// Client is the client's label of the message: shown with it, not given to the agent.
	Client map[string]string
}

// ChatKey is chat as runs and events keep it ("" for the main one); store.ErrNotFound when the
// sandbox has no such chat.
func (o *Orchestrator) ChatKey(ctx context.Context, sandboxID, chat string) (string, error) {
	if chat == "" || chat == MainChat {
		return "", nil
	}
	if _, err := o.Store.GetChat(ctx, sandboxID, chat); err != nil {
		return "", fmt.Errorf("chat %q: %w", chat, err)
	}
	return chat, nil
}

func chatTitle(title string) (string, error) {
	title = strings.TrimSpace(title)
	if utf8.RuneCountInString(title) > maxChatTitle {
		return "", fmt.Errorf("%w: title: at most %d characters", ErrBadRequest, maxChatTitle)
	}
	return title, nil
}

// CreateChat opens another conversation in the sandbox: its agent's session, messages and runs are
// its own, the workspace is shared.
func (o *Orchestrator) CreateChat(ctx context.Context, sandboxID, title string) (*model.Chat, error) {
	title, err := chatTitle(title)
	if err != nil {
		return nil, err
	}
	sb, err := o.Store.GetSandbox(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if sb.Status == model.StatusDeleting {
		return nil, fmt.Errorf("%w: sandbox is being deleted", ErrConflict)
	}
	c := &model.Chat{ID: idFor(ctx, "chat"), SandboxID: sandboxID, Title: title, CreatedAt: time.Now()}
	err = o.Store.CreateChat(ctx, c, maxChats)
	if errors.Is(err, store.ErrConflict) && keyedSeed(ctx) != "" {
		return o.Store.GetChat(ctx, sandboxID, c.ID) // an earlier attempt of this keyed request made it
	}
	if errors.Is(err, store.ErrTooMany) {
		return nil, fmt.Errorf("%w: a sandbox has at most %d chats", ErrQuota, maxChats)
	}
	if err != nil {
		return nil, err
	}
	return c, nil
}

// Chats are the sandbox's conversations, the main one first.
func (o *Orchestrator) Chats(ctx context.Context, sb *model.Sandbox) ([]*model.Chat, error) {
	chats, err := o.Store.ListChats(ctx, sb.ID)
	return append([]*model.Chat{{ID: MainChat, SandboxID: sb.ID, CreatedAt: sb.CreatedAt}}, chats...), err
}

// RenameChat sets the title of a chat other than the main one.
func (o *Orchestrator) RenameChat(ctx context.Context, sandboxID, chat, title string) (*model.Chat, error) {
	if chat == MainChat {
		return nil, fmt.Errorf("%w: the main chat has no title", ErrBadRequest)
	}
	title, err := chatTitle(title)
	if err != nil {
		return nil, err
	}
	c, err := o.Store.RenameChat(ctx, sandboxID, chat, title)
	if err != nil {
		return nil, fmt.Errorf("chat %q: %w", chat, err)
	}
	return c, nil
}

// Draft is the text being written in the sandbox now, nil when there is none, or when it is of
// another chat than the one asked for (nil: any).
func (o *Orchestrator) Draft(ctx context.Context, sandboxID string, chat *string) (*store.RunPartial, error) {
	d, err := o.Store.RunPartialOf(ctx, sandboxID)
	if err != nil || d == nil || chat == nil {
		return d, err
	}
	r, err := o.Store.GetRun(ctx, d.RunID)
	if errors.Is(err, store.ErrNotFound) || err == nil && r.ChatID != *chat {
		return nil, nil
	}
	return d, err
}

// givesWay refuses input to a run in progress while another chat waits (othersWait).
func (o *Orchestrator) givesWay(ctx context.Context, sandboxID, runID string) error {
	r, err := o.Store.GetRun(ctx, runID)
	if err != nil || r.Status != model.RunRunning {
		return nil // o.input answers
	}
	queued, err := o.Store.QueryRuns(ctx, store.Filter{SandboxID: sandboxID, Status: string(model.RunQueued)})
	if err != nil {
		return err
	}
	if othersWait(queued, r.ChatID) {
		return fmt.Errorf("%w: another chat of the sandbox waits, the run takes no more input; send it as a message (it becomes the chat's next run)", ErrConflict)
	}
	return nil
}

// othersWait says whether a run of another chat than chat waits among the sandbox's runs. The run in
// progress then takes no more messages of its own chat: they are its chat's next run, behind the
// one that waits, and the runner closes the conversation after its turn (?queued on its input).
func othersWait(runs []*model.Run, chat string) bool {
	for _, r := range runs {
		if r.Status == model.RunQueued && r.ChatID != chat {
			return true
		}
	}
	return false
}
