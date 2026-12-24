package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"agent-sandbox/internal/model"
	"agent-sandbox/internal/store"
)

// errCursorExpired: events after the reader's cursor were deleted (sandbox.event_retention).
var errCursorExpired = errors.New("the cursor is older than the events kept")

// startAfterPruned settles where a read of the event log starts. A cursor below what was deleted
// is refused (410, cursor_expired): going on from it would skip events without a word. A read
// from the beginning starts after what was deleted, which X-Events-Deleted-Through names, so its
// next pages are not refused for the gap behind it. false: the response is written. While
// nothing was deleted, nothing changes.
func (p *Platform) startAfterPruned(w http.ResponseWriter, r *http.Request, f *store.Filter) bool {
	through, err := p.prunedThrough(r.Context(), *f)
	switch {
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
		return false
	case f.AfterID > 0 && f.AfterID < through:
		writeLogErr(w, cursorExpired(f.AfterID, through))
		return false
	case f.AfterID < through:
		f.AfterID = through
		w.Header().Set("X-Events-Deleted-Through", strconv.FormatInt(through, 10))
	}
	return true
}

// firstEvents is the first page of a read: what was deleted is looked at again after it, so a
// deletion between startAfterPruned and the page is told too.
func (p *Platform) firstEvents(ctx context.Context, f store.Filter) ([]*model.Event, error) {
	evs, err := p.Orch.Store.QueryEvents(ctx, f)
	if err != nil {
		return nil, err
	}
	through, err := p.prunedThrough(ctx, f)
	if err != nil {
		return nil, err
	}
	if f.AfterID < through {
		return nil, cursorExpired(f.AfterID, through)
	}
	return evs, nil
}

func (p *Platform) prunedThrough(ctx context.Context, f store.Filter) (int64, error) {
	ep, ok := p.Orch.Store.(store.EventPruner)
	if !ok {
		return 0, nil
	}
	return ep.PrunedThrough(ctx, f)
}

func cursorExpired(after, through int64) error {
	return fmt.Errorf("%w: events after %d, up to %d, were deleted by the event retention; read again without a cursor, or after=%d for what is left", errCursorExpired, after, through, through)
}

func writeLogErr(w http.ResponseWriter, err error) {
	if errors.Is(err, errCursorExpired) {
		writeErr(w, http.StatusGone, err)
		return
	}
	writeErr(w, http.StatusInternalServerError, err)
}
