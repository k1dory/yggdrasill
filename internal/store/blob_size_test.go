package store

import (
	"errors"
	"testing"
)

func TestBlobSize(t *testing.T) {
	bothStores(t, func(t *testing.T, s Store) {
		mustDo(t, s.PutBlob(t.Context(), "fs/size/a", make([]byte, 300_000)))
		if n, err := s.BlobSize(t.Context(), "fs/size/a"); n != 300_000 || err != nil {
			t.Errorf("%d %v", n, err)
		}
		if _, err := s.BlobSize(t.Context(), "fs/size/none"); !errors.Is(err, ErrNotFound) {
			t.Errorf("no such blob: %v", err)
		}
	})
}
