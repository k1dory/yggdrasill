package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Defaults of FileLimits.
const (
	MaxFileBytes   = 25 << 20
	MaxUploadFiles = 50
	MaxUploadBytes = 200 << 20

	transferMemory = 256 << 20
	transferWait   = 15 * time.Second
	transferTime   = 2 * time.Minute
)

// FileLimits bounds workspace files and the memory their contents take in this process. Zero: the default.
type FileLimits struct {
	MaxFile        int64 `yaml:"max_file_bytes"`   // one file, read or written (25 MiB)
	MaxUploadFiles int   `yaml:"max_upload_files"` // files of one message (50)
	MaxUpload      int64 `yaml:"max_upload_bytes"` // files of one message together (200 MiB)
	// Memory is what contents on their way may take at a time (256 MiB), a tenant's at most half of
	// it. A transfer waits up to Wait for its share (15s), then gets 503, and has Transfer (2m) to
	// get the content in or out while it holds it.
	Memory   int64         `yaml:"memory_bytes"`
	Wait     time.Duration `yaml:"wait"`
	Transfer time.Duration `yaml:"transfer_timeout"`
}

func (l FileLimits) withDefaults() FileLimits {
	def := func(v *int64, d int64) {
		if *v == 0 {
			*v = d
		}
	}
	def(&l.MaxFile, MaxFileBytes)
	def(&l.MaxUpload, max(MaxUploadBytes, l.MaxFile))
	def(&l.Memory, max(transferMemory, 2*transferCost(l.MaxFile)))
	if l.MaxUploadFiles == 0 {
		l.MaxUploadFiles = MaxUploadFiles
	}
	if l.Wait == 0 {
		l.Wait = transferWait
	}
	if l.Transfer == 0 {
		l.Transfer = transferTime
	}
	return l
}

// Validate refuses limits no transfer could keep.
func (l FileLimits) Validate() error {
	if l.MaxFile < 0 || l.MaxUploadFiles < 0 || l.MaxUpload < 0 || l.Memory < 0 {
		return errors.New("a limit cannot be negative")
	}
	l = l.withDefaults()
	if l.MaxUpload < l.MaxFile {
		return errors.New("max_upload_bytes is less than max_file_bytes")
	}
	if l.Memory/2 < transferCost(l.MaxFile) {
		return fmt.Errorf("memory_bytes must be at least %d: four times max_file_bytes, a tenant gets half and a content takes twice its size", 2*transferCost(l.MaxFile))
	}
	return nil
}

// transferCost is the memory a content of size bytes takes: itself, and once more in the buffers of
// the database connection.
func transferCost(size int64) int64 { return 2 * max(size, 32<<10) }

// ErrBusy: too many files are on their way; again in a few seconds.
var ErrBusy = errors.New("too many file transfers at the moment, try again")

type transfers struct {
	total, each int64 // of everybody, of one tenant
	wait        time.Duration

	mu     sync.Mutex
	used   int64
	of     map[string]int64
	change chan struct{} // closed when something is given back
}

func newTransfers(l FileLimits) *transfers {
	return &transfers{total: l.Memory, each: l.Memory / 2, wait: l.Wait, of: map[string]int64{}, change: make(chan struct{})}
}

// Transfer reserves the memory for a content of up to size bytes of the tenant; done gives it back.
// Never take a second one before the first is given back: two could wait for each other.
func (o *Orchestrator) Transfer(ctx context.Context, tenant string, size int64) (done func(), err error) {
	t, cost := o.transfer, transferCost(size)
	timer := time.NewTimer(t.wait)
	defer timer.Stop()
	for {
		t.mu.Lock()
		if t.used+cost <= t.total && t.of[tenant]+cost <= t.each {
			t.used += cost
			t.of[tenant] += cost
			t.mu.Unlock()
			return sync.OnceFunc(func() { t.giveBack(tenant, cost) }), nil
		}
		change := t.change
		t.mu.Unlock()
		select {
		case <-change:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, ErrBusy
		}
	}
}

func (t *transfers) giveBack(tenant string, cost int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.used -= cost
	if t.of[tenant] -= cost; t.of[tenant] == 0 {
		delete(t.of, tenant)
	}
	close(t.change)
	t.change = make(chan struct{})
}
