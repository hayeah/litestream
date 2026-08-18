package httpfeed

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/file"
)

// feed holds the per-feed server state: a read-only file replica client,
// the configured feed identity, the current published position, and the
// long-poll waiter broadcast.
type feed struct {
	name       string
	id         string // effective feed identity; immutable configuration
	client     *file.ReplicaClient
	maxWaiters int
	logger     *slog.Logger

	mu      sync.Mutex
	pos     ltx.TXID      // max published L0 TXID; 0 if none yet
	wake    chan struct{} // closed and replaced when pos advances
	waiters int           // current long-poll waiters
}

func newFeed(name, id, replicaPath string, maxWaiters int, logger *slog.Logger) *feed {
	return &feed{
		name:       name,
		id:         id,
		client:     file.NewReplicaClient(replicaPath),
		maxWaiters: maxWaiters,
		logger:     logger.With("feed", name),
		wake:       make(chan struct{}),
	}
}

// position returns the current published position and the broadcast channel
// that closes on the next advance.
func (f *feed) position() (ltx.TXID, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pos, f.wake
}

// refreshPosition lists level 0 and advances the published position if the
// maximum TXID moved forward. Listing only observes fully published files:
// the file backend renames complete files into place atomically, so an
// advance implies the corresponding LTX file is readable.
func (f *feed) refreshPosition(ctx context.Context) error {
	itr, err := f.client.LTXFiles(ctx, 0, 0, false)
	if err != nil {
		return fmt.Errorf("list level 0: %w", err)
	}
	defer func() { _ = itr.Close() }()

	var maxTXID ltx.TXID
	for itr.Next() {
		if info := itr.Item(); info.MaxTXID > maxTXID {
			maxTXID = info.MaxTXID
		}
	}
	f.advance(maxTXID)
	return nil
}

// advance publishes a new position if txid moved forward, waking all current
// long-poll waiters.
func (f *feed) advance(txid ltx.TXID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if txid <= f.pos {
		return
	}
	f.pos = txid
	close(f.wake)
	f.wake = make(chan struct{})
}

// acquireWaiter reserves a long-poll waiter slot. It returns false when the
// feed is at its concurrent waiter limit.
func (f *feed) acquireWaiter() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.waiters >= f.maxWaiters {
		return false
	}
	f.waiters++
	return true
}

// releaseWaiter returns a long-poll waiter slot.
func (f *feed) releaseWaiter() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.waiters--
}
