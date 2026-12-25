package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"agent-sandbox/internal/harness"
	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
	"github.com/k1dory/acpx"
)

// chatRoutes mounts the conversation and workspace endpoints of a sandbox.
//
//	POST /v1/sandboxes/{id}/messages          send the next message (JSON or multipart with files)
//	GET  /v1/sandboxes/{id}/messages          the conversation after ?after (one page)
//	GET  /v1/sandboxes/{id}/messages/stream   the conversation as SSE: replay, then live
//	GET  /v1/sandboxes/{id}/messages/{message_id}     what became of a message
//	DELETE /v1/sandboxes/{id}/messages/{message_id}   cancel it before the agent gets it
//	POST /v1/sandboxes/{id}/messages/close    end the open conversation (the run finishes)
//	POST /v1/sandboxes/{id}/requests/{rid}    answer what the agent asks (a permission, a question)
//	GET  /v1/sandboxes/{id}/models            the models a message or a run may ask for
//	POST /v1/sandboxes/{id}/chats             open another conversation (messages, runs: chat)
//	GET  /v1/sandboxes/{id}/chats             the conversations, the main one first
//	GET  /v1/chats                            those of every sandbox, the latest activity first
//	PATCH /v1/sandboxes/{id}/chats/{chat}     rename one
//	DELETE /v1/sandboxes/{id}/chats/{chat}    delete one and what was said in it
//	DELETE /v1/sandboxes/{id}/chats/{chat}/messages  delete what was said, keep the chat (also main)
//	GET  /v1/sandboxes/{id}/files?path=&depth= list the workspace
//	GET  /v1/sandboxes/{id}/files/content?path= read a file
//	PUT  /v1/sandboxes/{id}/files/content?path= write a file (the body)
//	DELETE /v1/sandboxes/{id}/files?path=     delete a file or a directory
//	POST /v1/sandboxes/{id}/files/move        rename one
func (p *Platform) chatRoutes(mux *routeMux) {
	mux.HandleFunc("POST /v1/sandboxes/{id}/messages", p.auth(removeForm(p.idempotentUpload(p.sendMessage))))
	mux.HandleFunc("GET /v1/sandboxes/{id}/messages", p.auth(p.listMessages))
	mux.HandleFunc("GET /v1/sandboxes/{id}/messages/stream", p.auth(p.streamMessages))
	mux.HandleFunc("GET /v1/sandboxes/{id}/messages/{message_id}", p.auth(p.getMessage))
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/messages/{message_id}", p.auth(p.cancelMessage))
	mux.HandleFunc("POST /v1/sandboxes/{id}/messages/close", p.auth(p.closeConversation))
	mux.HandleFunc("GET /v1/sandboxes/{id}/models", p.auth(p.listModels))
	mux.HandleFunc("POST /v1/sandboxes/{id}/chats", p.auth(p.idempotent(p.createChat)))
	mux.HandleFunc("GET /v1/sandboxes/{id}/chats", p.auth(p.listChats))
	mux.HandleFunc("GET /v1/chats", p.auth(p.chatList))
	mux.HandleFunc("PATCH /v1/sandboxes/{id}/chats/{chat}", p.auth(p.renameChat))
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/chats/{chat}", p.auth(p.eraseChat(true)))
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/chats/{chat}/messages", p.auth(p.eraseChat(false)))
	mux.HandleFunc("POST /v1/sandboxes/{id}/requests/{request_id}", p.auth(p.idempotent(p.replyRequest)))
	mux.HandleFunc("GET /v1/sandboxes/{id}/files", p.auth(p.listFiles))
	mux.HandleFunc("GET /v1/sandboxes/{id}/files/content", p.auth(p.readFile))
	mux.HandleFunc("PUT /v1/sandboxes/{id}/files/content", p.auth(p.writeFile))
	mux.HandleFunc("DELETE /v1/sandboxes/{id}/files", p.auth(p.deleteFile))
	mux.HandleFunc("POST /v1/sandboxes/{id}/files/move", p.auth(p.moveFile))
	p.gitRoutes(mux)
}

// MessageRequest is the JSON body of POST /messages.
type MessageRequest struct {
	Text string `json:"text"`
	// Attachments names workspace files already uploaded (PUT /files/content) that the message
	// refers to; they are listed after the text so the agent knows where to look.
	Attachments []string `json:"attachments,omitempty"`
	// Model is one of GET /models; absent: the profile's own.
	Model string `json:"model,omitempty"`
	// Chat is one of GET /chats; absent: the main one.
	Chat string `json:"chat,omitempty"`
	// Instructions and Permissions hold for the run that carries the message.
	model.TurnSettings
	// Client is the client's own label: returned with the message, never given to the agent.
	Client map[string]string `json:"client,omitempty"`
}

// MessageResponse says which run carries the message and how it got there.
type MessageResponse struct {
	Run      *model.Run `json:"run"`
	Delivery string     `json:"delivery"` // input | resumed | new
	Files    []string   `json:"files,omitempty"`
	// MessageID names the message in the conversation, GET and DELETE .../messages/{message_id}.
	MessageID string `json:"message_id,omitempty"`
}

var uploadNameRe = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// sendMessage: JSON {text, attachments} or multipart/form-data with a text field and file
// parts (each written to a new file of uploads/ in the workspace before the message is sent).
func (p *Platform) sendMessage(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	id := r.PathValue("id")
	var req MessageRequest
	var uploaded []string
	written := &uploads{} // what is taken back when the message is refused
	if isMultipart(r) {
		// Capped as a whole (every file at its cap, see body.go), so what ParseMultipartForm
		// spills to disk is bounded too; a form the idempotency middleware already parsed is
		// not parsed again.
		capBody(w, r, p.multipartLimit())
		if err := r.ParseMultipartForm(multipartMemory); err != nil {
			writeBodyErr(w, err)
			return
		}
		// The parser stops at the closing boundary; what follows (the epilogue) counts against
		// the cap too, and is read to its end before anything is written or sent.
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			writeBodyErr(w, err)
			return
		}
		req.Text, req.Model, req.Chat = r.FormValue("text"), r.FormValue("model"), r.FormValue("chat")
		req.Instructions = r.FormValue("instructions")
		if v := r.FormValue("permissions"); v != "" {
			dec := json.NewDecoder(strings.NewReader(v))
			dec.DisallowUnknownFields()
			err := dec.Decode(&req.Permissions)
			if err == nil && dec.More() {
				err = errors.New("one JSON object is expected")
			}
			if err != nil {
				writeErr(w, http.StatusBadRequest, fmt.Errorf("permissions: %w", err))
				return
			}
		}
		if v := r.FormValue("client"); v != "" && json.Unmarshal([]byte(v), &req.Client) != nil {
			writeErr(w, http.StatusBadRequest, errors.New("client: want a JSON object of strings"))
			return
		}
		// Before anything is written to the workspace.
		err := p.Orch.CheckModel(r.Context(), sb, req.Model)
		if err == nil {
			err = orchestrator.CheckClient(req.Client)
		}
		if err == nil {
			err = p.Orch.CheckSettings(sb, &req.TurnSettings)
		}
		if err == nil {
			_, err = p.Orch.ChatKey(r.Context(), id, req.Chat)
		}
		if err != nil {
			writeOrchErr(w, err)
			return
		}
		files := r.MultipartForm.File["file"]
		if err := checkUploads(files, p.Orch.Cfg.Files); err != nil {
			writeErr(w, http.StatusRequestEntityTooLarge, err)
			return
		}
		up, err := p.writeUploads(r, sb, files)
		if err != nil {
			if errors.Is(err, errUploadName) {
				writeErr(w, http.StatusBadRequest, err)
			} else {
				writeOrchErr(w, err)
			}
			return
		}
		written, uploaded = up, up.paths
		req.Attachments = append(req.Attachments, uploaded...)
	} else {
		if err := decodeJSON(w, r, &req); err != nil {
			writeBodyErr(w, err)
			return
		}
	}
	text := strings.TrimSpace(req.Text)
	if len(req.Attachments) > 0 {
		var paths []string
		for _, a := range req.Attachments {
			cp, err := orchestrator.CleanFSPath(a)
			if err != nil || cp == "." || !harness.AttachmentPath("/workspace/"+cp) {
				writeErr(w, http.StatusBadRequest, fmt.Errorf("attachment path %q", a))
				return
			}
			paths = append(paths, "/workspace/"+cp)
		}
		// Listed after the text (every harness reads it); an ACP agent gets them as resource links.
		text = harness.WithAttachments(text, paths)
	}
	// Under an Idempotency-Key, Say delivers the message once for every attempt: a later one
	// gets the earlier one's delivery (see Orchestrator.Say).
	run, delivery, message, err := p.Orch.Send(r.Context(), id, text, orchestrator.To{Chat: req.Chat, Model: req.Model, Settings: &req.TurnSettings, Files: uploaded, Client: req.Client})
	if err != nil {
		if run == nil && notSaid(err) {
			p.removeUploads(r, sb, written)
		}
		writeOrchErr(w, err)
		return
	}
	if err := p.settleUploads(r, sb, written); err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, MessageResponse{Run: run, Delivery: delivery, Files: written.paths, MessageID: message})
}

func (p *Platform) listModels(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	models, err := p.Orch.Models(r.Context(), sb)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, models)
}

func (p *Platform) createChat(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	var req struct {
		Title string `json:"title"`
	}
	if err := decodeJSON(w, r, &req); err != nil {
		writeBodyErr(w, err)
		return
	}
	c, err := p.Orch.CreateChat(r.Context(), r.PathValue("id"), req.Title)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, c)
}

func (p *Platform) listChats(w http.ResponseWriter, r *http.Request) {
	sb, ok := p.sandbox(w, r)
	if !ok {
		return
	}
	chats, err := p.Orch.Chats(r.Context(), sb)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, chats)
}

func (p *Platform) renameChat(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	var req struct {
		Title *string `json:"title"`
	}
	if err := decodeJSON(w, r, &req); err != nil {
		writeBodyErr(w, err)
		return
	}
	if req.Title == nil {
		writeErr(w, http.StatusBadRequest, errors.New("title is required"))
		return
	}
	c, err := p.Orch.RenameChat(r.Context(), r.PathValue("id"), r.PathValue("chat"), *req.Title)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c)
}

// eraseChat deletes what was said in a chat, and with drop the chat itself.
func (p *Platform) eraseChat(drop bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := p.sandbox(w, r); !ok {
			return
		}
		done, err := p.Orch.EraseChat(r.Context(), r.PathValue("id"), r.PathValue("chat"), drop)
		writeErased(w, done, err)
	}
}

// writeErased: 204 when nothing is left, 202 while the server is still deleting.
func writeErased(w http.ResponseWriter, done bool, err error) {
	switch {
	case err != nil:
		writeOrchErr(w, err)
	case done:
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusAccepted)
	}
}

// chatParam reads ?chat: nil without it (every chat), else the chat as runs and events keep it. A
// chat the sandbox does not have is answered here (ok false).
func (p *Platform) chatParam(w http.ResponseWriter, r *http.Request, q *query) (chat *string, ok bool) {
	if !q.has("chat") {
		return nil, true
	}
	key, err := p.Orch.ChatKey(r.Context(), r.PathValue("id"), q.str("chat"))
	if err != nil {
		writeOrchErr(w, err)
		return nil, false
	}
	return &key, true
}

// conversationView reads what a reader of the conversation asks for: ?raw and ?tools=full.
func conversationView(q *query) orchestrator.View {
	v := orchestrator.View{Raw: q.boolean("raw", false)}
	switch q.str("tools") {
	case "":
	case "full":
		v.Tools = true
	default:
		q.fail("tools", errors.New("must be full"))
	}
	return v
}

func (p *Platform) listMessages(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	q := &query{r: r}
	after, limit, view := q.int64("after", 0), q.limit(500, 5000), conversationView(q)
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	var ok bool
	if view.Chat, ok = p.chatParam(w, r, q); !ok {
		return
	}
	msgs, next, err := p.Orch.Conversation(r.Context(), r.PathValue("id"), after, limit, view)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("X-Next-Cursor", strconv.FormatInt(next, 10))
	writeJSON(w, http.StatusOK, msgs)
}

// streamMessages replays the conversation after ?after (or Last-Event-ID), then follows it.
func (p *Platform) streamMessages(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	q := &query{r: r}
	after, view, partial := q.int64("after", 0), conversationView(q), q.boolean("partial", false)
	partial = partial && !p.Orch.Cfg.NoPartialText
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, errors.New("Last-Event-ID must be an integer"))
			return
		}
		after = n
	}
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	var ok bool
	if view.Chat, ok = p.chatParam(w, r, q); !ok {
		return
	}
	types := []string{model.EventRunQueued, model.EventInput, model.EventRunOutput, model.EventRunDone}
	if partial {
		types = append(types, model.EventRunPartial)
	}
	var shown draftShown
	streamSSE(w, r, hubWake(p.Hub, id, types...), 15*time.Second, after, func(ctx context.Context, after int64) ([]sseItem, int64, error) {
		// The draft is read before the log and sent after it: one that is over by now has its
		// finished message in what is read next.
		var draft *store.RunPartial
		if partial {
			var err error
			if draft, err = p.Orch.Draft(ctx, id, view.Chat); err != nil {
				return nil, after, err
			}
		}
		msgs, next, err := p.Orch.Conversation(ctx, id, after, ssePageSize, view)
		items := make([]sseItem, 0, len(msgs))
		for _, m := range msgs {
			items = append(items, sseItem{ID: m.ID, Event: m.Role, Data: m})
		}
		if partial && err == nil && next <= after { // the log is read to its end
			for _, f := range shown.frames(draft) {
				items = append(items, sseItem{Event: "partial", Data: f, NoID: true})
			}
		}
		return items, next, err
	})
}

// closeConversation ends the run in progress gracefully (its harness input is closed).
func (p *Platform) closeConversation(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	id := r.PathValue("id")
	chat, ok := p.chatParam(w, r, &query{r: r})
	if !ok {
		return
	}
	run, err := p.Orch.Store.RunningRun(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) || err == nil && chat != nil && run.ChatID != *chat {
		writeErr(w, http.StatusConflict, errors.New("no conversation is open"))
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	closed, err := p.Orch.CloseRun(r.Context(), id, run.ID)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, closed) // the run as it is now, not as it was before the close
}

func (p *Platform) closeRun(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.ownRun(w, r); !ok {
		return
	}
	run, err := p.Orch.CloseRun(r.Context(), r.PathValue("id"), r.PathValue("run"))
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, run)
}

// ReplyResponse names the run the reply went to.
type ReplyResponse struct {
	RunID     string `json:"run_id"`
	RequestID string `json:"request_id"`
}

// replyRequest: JSON {run_id, option_id} for a permission, {run_id, action, content} for a
// question; run_id is the request turn's (the run that asked). The runner answers the agent and
// writes the resolution (role resolved in the conversation).
func (p *Platform) replyRequest(w http.ResponseWriter, r *http.Request) {
	if _, ok := p.sandbox(w, r); !ok {
		return
	}
	var body struct {
		acpx.Reply
		RunID string `json:"run_id"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeBodyErr(w, err)
		return
	}
	reply := body.Reply
	reply.RequestID = r.PathValue("request_id")
	run, err := p.Orch.Reply(r.Context(), r.PathValue("id"), body.RunID, reply)
	if err != nil {
		writeOrchErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, ReplyResponse{RunID: run.ID, RequestID: reply.RequestID})
}
