package httpapi

import (
	"net/http"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/orchestrator"
	"agent-sandbox/internal/store"
)

// ChatPage is the answer of GET /v1/chats.
type ChatPage struct {
	Chats      []*model.ChatState `json:"chats"`
	NextCursor string             `json:"next_cursor,omitempty"` // absent: the last page
}

// chatList is the chats of all sandboxes the caller sees, the latest activity first. It is read from
// the store alone: no sandbox wakes, and reading is not activity.
func (p *Platform) chatList(w http.ResponseWriter, r *http.Request) {
	q := &query{r: r}
	limit := q.limit(50, 200)
	f := store.ChatFilter{Owner: q.str("owner"), Cursor: q.cursor("cursor"), Limit: limit + 1}
	if q.err != nil {
		writeErr(w, http.StatusBadRequest, q.err)
		return
	}
	tenant, ok := scopeTenant(w, r, q.str("tenant"), false)
	if !ok {
		return
	}
	f.Tenant = tenant
	chats, err := p.Orch.Store.QueryChats(r.Context(), f)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	page := ChatPage{Chats: chats}
	if len(chats) > limit {
		page.Chats = chats[:limit]
		page.NextCursor = store.ChatCursor(chats[limit-1]).Encode()
	}
	if page.Chats == nil {
		page.Chats = []*model.ChatState{}
	}
	for _, c := range page.Chats {
		if c.ID == "" {
			c.ID = orchestrator.MainChat
		}
	}
	writeJSON(w, http.StatusOK, page)
}
