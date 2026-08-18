package httpfeed

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpauth"
)

// FeedIDFilename is the name of the feed identity file at the replica root.
const FeedIDFilename = "feed-id"

// watchInterval is the safety interval for position refresh when filesystem
// notifications are unavailable or missed.
const watchInterval = 5 * time.Second

// feedIDRegex is the grammar for a persisted feed identity: 32 lowercase
// hex characters (16 random bytes).
var feedIDRegex = regexp.MustCompile(`^[0-9a-f]{32}$`)

// feed holds the per-feed server state: a read-only file replica client,
// the persisted feed identity, the current published position, and the SSE
// subscriber registry.
type feed struct {
	name          string
	client        *file.ReplicaClient
	authMode      httpauth.Mode
	verifier      *httpauth.Verifier
	maxEventConns int
	logger        *slog.Logger

	mu   sync.Mutex
	id   string
	pos  ltx.TXID // max published L0 TXID; 0 if none yet
	subs map[chan litestream.Position]struct{}
}

func newFeed(name, replicaPath string, authMode httpauth.Mode, verifier *httpauth.Verifier, maxEventConns int, logger *slog.Logger) *feed {
	return &feed{
		name:          name,
		client:        file.NewReplicaClient(replicaPath),
		authMode:      authMode,
		verifier:      verifier,
		maxEventConns: maxEventConns,
		logger:        logger.With("feed", name),
		subs:          make(map[chan litestream.Position]struct{}),
	}
}

// ensureID loads the persisted feed identity, generating and persisting a
// new one if none exists yet. The identity survives process restarts; a
// deliberate history reset replaces the file before serving new files.
func (f *feed) ensureID() error {
	filename := filepath.Join(f.client.Path(), FeedIDFilename)

	if buf, err := os.ReadFile(filename); err == nil {
		id := strings.TrimRight(string(buf), "\r\n")
		if !feedIDRegex.MatchString(id) {
			return fmt.Errorf("feed %q: malformed feed identity file", f.name)
		}
		f.mu.Lock()
		f.id = id
		f.mu.Unlock()
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("feed %q: read feed identity: %w", f.name, err)
	}

	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Errorf("feed %q: generate feed identity: %w", f.name, err)
	}
	id := hex.EncodeToString(b)

	// Persist atomically: write to a temp file then rename.
	if err := os.MkdirAll(f.client.Path(), 0o755); err != nil {
		return fmt.Errorf("feed %q: create replica root: %w", f.name, err)
	}
	tmpFilename := filename + ".tmp"
	if err := os.WriteFile(tmpFilename, []byte(id+"\n"), 0o644); err != nil {
		return fmt.Errorf("feed %q: write feed identity: %w", f.name, err)
	}
	if err := os.Rename(tmpFilename, filename); err != nil {
		return fmt.Errorf("feed %q: write feed identity: %w", f.name, err)
	}

	f.mu.Lock()
	f.id = id
	f.mu.Unlock()
	return nil
}

// state returns the feed identity and the current published position.
func (f *feed) state() (id string, pos ltx.TXID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.id, f.pos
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

// advance publishes a new position to SSE subscribers if txid moved
// forward. Subscriber channels are buffered(1) and coalesce by dropping
// when full; notifications are advisory and may be lost.
func (f *feed) advance(txid ltx.TXID) {
	f.mu.Lock()
	if txid <= f.pos {
		f.mu.Unlock()
		return
	}
	f.pos = txid
	pos := litestream.Position{FeedID: f.id, TXID: txid}
	subs := make([]chan litestream.Position, 0, len(f.subs))
	for ch := range f.subs {
		subs = append(subs, ch)
	}
	f.mu.Unlock()

	positionTXIDGaugeVec.WithLabelValues(f.name).Set(float64(txid))

	for _, ch := range subs {
		select {
		case ch <- pos:
		default: // coalesce: drop when full
		}
	}
}

// subscribe registers an SSE subscriber. It returns false when the feed is
// at its concurrent event stream limit.
func (f *feed) subscribe() (chan litestream.Position, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.subs) >= f.maxEventConns {
		return nil, false
	}
	ch := make(chan litestream.Position, 1)
	f.subs[ch] = struct{}{}
	eventConnectionsGaugeVec.WithLabelValues(f.name).Set(float64(len(f.subs)))
	return ch, true
}

// unsubscribe removes an SSE subscriber.
func (f *feed) unsubscribe(ch chan litestream.Position) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.subs, ch)
	eventConnectionsGaugeVec.WithLabelValues(f.name).Set(float64(len(f.subs)))
}

// watch triggers position refreshes from filesystem notifications on the
// level 0 directory plus a safety ticker. The directory may not exist at
// startup; establishing the watch is retried on the ticker path without
// ever failing the feed.
func (f *feed) watch(ctx context.Context) {
	var events chan fsnotify.Event
	var errs chan error

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		f.logger.Warn("fsnotify unavailable; refreshing position by polling only", "error", err)
	} else {
		defer func() { _ = watcher.Close() }()
		events, errs = watcher.Events, watcher.Errors
	}

	watching := false
	tryWatch := func() {
		if watcher == nil || watching {
			return
		}
		if err := watcher.Add(f.client.LTXLevelDir(0)); err == nil {
			watching = true
		}
	}
	tryWatch()

	ticker := time.NewTicker(watchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-events:
			if err := f.refreshPosition(ctx); err != nil && ctx.Err() == nil {
				f.logger.Warn("position refresh failed", "error", err)
			}
		case err := <-errs:
			f.logger.Debug("fsnotify watch error", "error", err)
			watching = false
		case <-ticker.C:
			tryWatch()
			if err := f.refreshPosition(ctx); err != nil && ctx.Err() == nil {
				f.logger.Warn("position refresh failed", "error", err)
			}
		}
	}
}
