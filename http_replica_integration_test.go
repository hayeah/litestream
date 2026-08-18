package litestream_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpauth"
	"github.com/benbjohnson/litestream/httpfeed"
	"github.com/benbjohnson/litestream/httpreplica"
	"github.com/benbjohnson/litestream/internal/testingutil"
)

// End-to-end coverage of the HTTP read replica: a real litestream.DB
// replicating to a file replica, an httpfeed server over that replica
// directory, and an httpreplica client restoring and following through it.
//
// The package-level tests in httpfeed/ and httpreplica/ cover the wire
// protocol in isolation; these tests exercise the whole path, including
// litestream.Replica's follow loop and its ErrReplicaInvalidated handling.

// httpFeedName is the feed name used by these tests.
const httpFeedName = "testfeed"

// rewrittenFeedID is a syntactically valid feed identity, distinct from any
// identity the server generates, used to simulate a deliberate history reset.
const rewrittenFeedID = "0123456789abcdef0123456789abcdef"

// httpFeedTest is the fixture shared by these tests: a source database, the
// file replica it publishes to, and an httpfeed server serving that replica.
type httpFeedTest struct {
	tb testing.TB

	DB    *litestream.DB
	SQLDB *sql.DB

	// ReplicaDir is the file replica root that the feed server serves.
	ReplicaDir string
	// FileReplica publishes the source database into ReplicaDir.
	FileReplica *litestream.Replica

	addr   string
	server *httpfeed.Server
}

// newHTTPFeedTest returns a started fixture: a database holding one row in a
// "t" table, fully published to the file replica (including a snapshot, so a
// restore has a base to build from), with the feed server serving it.
func newHTTPFeedTest(tb testing.TB) *httpFeedTest {
	tb.Helper()
	ctx := context.Background()

	db, sqldb := testingutil.MustOpenDBs(tb)
	tb.Cleanup(func() { testingutil.MustCloseDBs(tb, db, sqldb) })

	h := &httpFeedTest{
		tb:         tb,
		DB:         db,
		SQLDB:      sqldb,
		ReplicaDir: tb.TempDir(),
		addr:       "127.0.0.1:0",
	}
	h.FileReplica = litestream.NewReplicaWithClient(db, file.NewReplicaClient(h.ReplicaDir))

	h.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)`)
	h.Exec(`INSERT INTO t VALUES (1, 'initial')`)
	h.Sync()

	// A snapshot gives the restore plan a base to build from.
	if _, err := db.Snapshot(ctx); err != nil {
		tb.Fatal(err)
	}
	h.Sync()

	h.StartServer()
	tb.Cleanup(h.StopServer)
	return h
}

// Exec runs a statement against the source database.
func (h *httpFeedTest) Exec(query string, args ...any) {
	h.tb.Helper()
	if _, err := h.SQLDB.ExecContext(context.Background(), query, args...); err != nil {
		h.tb.Fatalf("exec %q: %v", query, err)
	}
}

// Sync flushes the source database into the file replica, making everything
// written so far visible to the feed server.
func (h *httpFeedTest) Sync() {
	h.tb.Helper()
	ctx := context.Background()
	if err := h.DB.Sync(ctx); err != nil {
		h.tb.Fatalf("db sync: %v", err)
	}
	if err := h.FileReplica.Sync(ctx); err != nil {
		h.tb.Fatalf("replica sync: %v", err)
	}
}

// StartServer starts a feed server over the replica directory. The first
// start binds an ephemeral port and remembers it, so a later restart comes
// back on the same address and existing clients keep their base URL.
func (h *httpFeedTest) StartServer() {
	h.tb.Helper()
	if h.server != nil {
		h.tb.Fatal("feed server already started")
	}

	config := httpfeed.Config{
		Addr: h.addr,
		Feeds: []httpfeed.FeedConfig{{
			Name:        httpFeedName,
			ReplicaPath: h.ReplicaDir,
			AuthMode:    httpauth.ModeNone,
		}},
		HeartbeatEvery: time.Second,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	// The ephemeral port released by a preceding StopServer can briefly be
	// unavailable to rebind. Only the bind is retried here; nothing under
	// test is retried.
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := httpfeed.NewServer(config)
		if err != nil {
			h.tb.Fatalf("new feed server: %v", err)
		}
		if err := s.Start(context.Background()); err == nil {
			h.server = s
			h.addr = s.Addr()
			return
		} else if time.Now().After(deadline) {
			h.tb.Fatalf("start feed server on %s: %v", h.addr, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// StopServer shuts the feed server down. It is safe to call when stopped.
func (h *httpFeedTest) StopServer() {
	h.tb.Helper()
	if h.server == nil {
		return
	}
	if err := h.server.Close(); err != nil {
		h.tb.Fatalf("close feed server: %v", err)
	}
	h.server = nil
}

// RewriteFeedID replaces the persisted feed identity, simulating a
// deliberate history reset on the serving side.
func (h *httpFeedTest) RewriteFeedID(id string) {
	h.tb.Helper()
	path := filepath.Join(h.ReplicaDir, httpfeed.FeedIDFilename)
	if err := os.WriteFile(path, []byte(id+"\n"), 0o644); err != nil {
		h.tb.Fatalf("rewrite feed id: %v", err)
	}
}

// FeedURL returns the base URL of the served feed.
func (h *httpFeedTest) FeedURL() string {
	return fmt.Sprintf("http://%s/v1/feeds/%s", h.addr, httpFeedName)
}

// NewClient returns an initialized HTTP replica client for the feed. The
// optional hook adjusts the configuration before the client is built.
func (h *httpFeedTest) NewClient(configure func(*httpreplica.Config)) *httpreplica.ReplicaClient {
	h.tb.Helper()

	config := httpreplica.Config{
		URL:          h.FeedURL(),
		AuthMode:     httpauth.ModeNone,
		PollInterval: 100 * time.Millisecond,
	}
	if configure != nil {
		configure(&config)
	}

	c, err := httpreplica.NewReplicaClient(config)
	if err != nil {
		h.tb.Fatalf("new http replica client: %v", err)
	}
	// Mirrors what the restore command does: pin the feed identity before
	// any follow loop starts.
	if err := c.Init(context.Background()); err != nil {
		h.tb.Fatalf("init http replica client: %v", err)
	}
	return c
}

// follower is a running follow-mode restore driven by an HTTP replica.
type follower struct {
	// OutputPath is the materialized follower database.
	OutputPath string
	// Cancel stops the follow loop.
	Cancel context.CancelFunc
	// Err receives the follow loop's terminal error exactly once.
	Err <-chan error
}

// startFollow begins a follow-mode restore into a fresh path. The follow
// context is always cancelled during cleanup, so a failing test never leaks
// the goroutine.
func startFollow(tb testing.TB, client litestream.ReplicaClient, interval time.Duration) *follower {
	tb.Helper()

	outputPath := filepath.Join(tb.TempDir(), "follower.db")
	ctx, cancel := context.WithCancel(context.Background())
	tb.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: interval,
		})
	}()
	return &follower{OutputPath: outputPath, Cancel: cancel, Err: errCh}
}

// RequireCleanShutdown cancels the follow loop and asserts it exits without
// error, which is the contract for a context-cancelled follow.
func (f *follower) RequireCleanShutdown(tb testing.TB) {
	tb.Helper()
	f.Cancel()
	select {
	case err := <-f.Err:
		if err != nil {
			tb.Fatalf("follow returned error: %v", err)
		}
	case <-time.After(30 * time.Second):
		tb.Fatal("follow did not shut down after context cancellation")
	}
}

// waitFor polls cond until it holds or the deadline expires.
func waitFor(tb testing.TB, timeout time.Duration, what string, cond func() bool) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitForBootstrap waits until a follow-mode restore has materialized its
// output database.
func waitForBootstrap(tb testing.TB, outputPath string) {
	tb.Helper()
	waitFor(tb, 30*time.Second, "follower bootstrap at "+outputPath, func() bool {
		_, err := os.Stat(outputPath)
		return err == nil
	})
}

// waitForValue waits until the follower database contains a row with the
// given value. Transient query errors are expected while pages are being
// applied underneath the reader, so they simply retry.
func waitForValue(tb testing.TB, outputPath, value string) {
	tb.Helper()
	waitFor(tb, 30*time.Second, fmt.Sprintf("follower %s to contain %q", outputPath, value), func() bool {
		d, err := sql.Open("sqlite", outputPath)
		if err != nil {
			return false
		}
		defer func() { _ = d.Close() }()

		var n int
		err = d.QueryRowContext(context.Background(), `SELECT COUNT(*) FROM t WHERE value = ?`, value).Scan(&n)
		return err == nil && n > 0
	})
}

// TestHTTPReplica_Restore_MatchesFileReplica verifies that a bootstrap
// restore over HTTP produces exactly the database a direct file-replica
// restore produces. Restore is a deterministic LTX decode, so the two
// outputs must be byte-identical.
func TestHTTPReplica_Restore_MatchesFileReplica(t *testing.T) {
	h := newHTTPFeedTest(t)

	h.Exec(`INSERT INTO t VALUES (2, 'second')`)
	h.Sync()

	ctx := context.Background()
	dir := t.TempDir()

	filePath := filepath.Join(dir, "from-file.db")
	fileReplica := litestream.NewReplicaWithClient(nil, file.NewReplicaClient(h.ReplicaDir))
	if err := fileReplica.Restore(ctx, litestream.RestoreOptions{OutputPath: filePath}); err != nil {
		t.Fatalf("restore from file replica: %v", err)
	}

	httpPath := filepath.Join(dir, "from-http.db")
	httpReplica := litestream.NewReplicaWithClient(nil, h.NewClient(nil))
	if err := httpReplica.Restore(ctx, litestream.RestoreOptions{OutputPath: httpPath}); err != nil {
		t.Fatalf("restore from http replica: %v", err)
	}

	fileBuf, err := os.ReadFile(filePath)
	if err != nil {
		t.Fatal(err)
	}
	httpBuf, err := os.ReadFile(httpPath)
	if err != nil {
		t.Fatal(err)
	}

	if len(fileBuf) != len(httpBuf) {
		t.Fatalf("restore size mismatch: file=%d http=%d", len(fileBuf), len(httpBuf))
	}
	for i := range fileBuf {
		if fileBuf[i] != httpBuf[i] {
			t.Fatalf("restore byte mismatch at offset %d: file=%#x http=%#x", i, fileBuf[i], httpBuf[i])
		}
	}

	// The restored database is also functionally correct.
	d := testingutil.MustOpenSQLDB(t, httpPath)
	defer testingutil.MustCloseSQLDB(t, d)

	var n int
	if err := d.QueryRowContext(ctx, `SELECT COUNT(*) FROM t`).Scan(&n); err != nil {
		t.Fatal(err)
	} else if n != 2 {
		t.Fatalf("row count=%d, want 2", n)
	}
}

// TestHTTPReplica_Follow verifies that a follow-mode restore over HTTP
// applies transactions committed after the bootstrap, and that the advisory
// SSE notifier reports the feed position.
func TestHTTPReplica_Follow(t *testing.T) {
	h := newHTTPFeedTest(t)
	client := h.NewClient(nil)

	f := startFollow(t, client, 50*time.Millisecond)
	waitForBootstrap(t, f.OutputPath)

	// A notifier connecting from position zero is told the current position
	// immediately, which exercises the SSE path independently of the
	// reconciliation loop that owns correctness.
	posCtx, posCancel := context.WithCancel(context.Background())
	defer posCancel()
	positions := client.Positions(posCtx, func() ltx.TXID { return 0 })

	select {
	case pos, ok := <-positions:
		if !ok {
			t.Fatal("position channel closed before delivering an event")
		}
		if pos.TXID == 0 {
			t.Fatalf("position event carries zero txid: %+v", pos)
		}
		if pos.FeedID != client.FeedID() {
			t.Fatalf("position feed id=%q, want pinned %q", pos.FeedID, client.FeedID())
		}
	case <-time.After(30 * time.Second):
		t.Fatal("no position event received")
	}

	// Subsequent transactions reach the follower.
	for i, value := range []string{"follow-1", "follow-2"} {
		h.Exec(`INSERT INTO t VALUES (?, ?)`, i+2, value)
		h.Sync()
		waitForValue(t, f.OutputPath, value)
	}

	posCancel()
	requireClosed(t, positions)

	f.RequireCleanShutdown(t)
}

// requireClosed drains any buffered positions and requires the channel to
// close, which is the notifier's contract on context cancellation.
func requireClosed(tb testing.TB, positions <-chan litestream.Position) {
	tb.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case _, ok := <-positions:
			if !ok {
				return
			}
		case <-deadline:
			tb.Fatal("position channel did not close after context cancellation")
		}
	}
}

// TestHTTPReplica_Follow_EventStreamDisabled verifies that convergence does
// not depend on the notifier: with the SSE stream turned off, the follower's
// periodic reconciliation alone still catches up. Correctness is owned by
// reconciliation; events only reduce latency.
func TestHTTPReplica_Follow_EventStreamDisabled(t *testing.T) {
	h := newHTTPFeedTest(t)

	disabled := false
	client := h.NewClient(func(c *httpreplica.Config) { c.EventStream = &disabled })

	// The notifier must hand back a channel that never delivers and closes
	// on cancellation.
	posCtx, posCancel := context.WithCancel(context.Background())
	positions := client.Positions(posCtx, func() ltx.TXID { return 0 })
	select {
	case pos, ok := <-positions:
		t.Fatalf("received %+v (open=%v) from a disabled event stream", pos, ok)
	case <-time.After(100 * time.Millisecond):
	}
	posCancel()
	requireClosed(t, positions)

	f := startFollow(t, client, 50*time.Millisecond)
	waitForBootstrap(t, f.OutputPath)

	h.Exec(`INSERT INTO t VALUES (2, 'poll-only')`)
	h.Sync()
	waitForValue(t, f.OutputPath, "poll-only")

	f.RequireCleanShutdown(t)
}

// TestHTTPReplica_Follow_FeedIdentityChange verifies that a history reset on
// the serving side stops the follower instead of letting it mix histories:
// the follow loop must return an error satisfying
// errors.Is(err, litestream.ErrReplicaInvalidated).
func TestHTTPReplica_Follow_FeedIdentityChange(t *testing.T) {
	h := newHTTPFeedTest(t)
	client := h.NewClient(nil)

	pinned := client.FeedID()
	if pinned == "" {
		t.Fatal("client did not pin a feed identity at Init")
	}
	if pinned == rewrittenFeedID {
		t.Fatalf("generated feed identity collided with the test constant %q", rewrittenFeedID)
	}

	f := startFollow(t, client, 50*time.Millisecond)
	waitForBootstrap(t, f.OutputPath)

	// Reset the served history identity and bring the feed back on the same
	// address, so the client keeps its base URL and its pinned identity.
	h.StopServer()
	h.RewriteFeedID(rewrittenFeedID)
	h.StartServer()

	select {
	case err := <-f.Err:
		if err == nil {
			t.Fatal("follow returned nil after the feed identity changed")
		}
		if !errors.Is(err, litestream.ErrReplicaInvalidated) {
			t.Fatalf("follow error %v does not satisfy errors.Is(err, litestream.ErrReplicaInvalidated)", err)
		}
		var changed *httpreplica.ErrFeedChanged
		if !errors.As(err, &changed) {
			t.Fatalf("follow error %v is not an *httpreplica.ErrFeedChanged", err)
		}
		if changed.Pinned != pinned {
			t.Fatalf("ErrFeedChanged.Pinned=%q, want %q", changed.Pinned, pinned)
		}
		if changed.Remote != rewrittenFeedID {
			t.Fatalf("ErrFeedChanged.Remote=%q, want %q", changed.Remote, rewrittenFeedID)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("follow did not stop after the feed identity changed")
	}
}

// TestHTTPReplica_Follow_ResumeRejectedSentinel asserts that follow-mode
// resume validation failures carry ErrFollowResumeRejected, which the CLI
// uses to rebootstrap a follower instead of wedging in a restart loop
// (upstream issue #1385 makes this a normal restart condition).
func TestHTTPReplica_Follow_ResumeRejectedSentinel(t *testing.T) {
	h := newHTTPFeedTest(t)
	client := h.NewClient(nil)

	ctx := context.Background()

	// Resume validation only runs against the snapshot level; promote the
	// L0 snapshot there, as periodic snapshot compaction does in any
	// long-running replica.
	fc := file.NewReplicaClient(h.ReplicaDir)
	rc, err := fc.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
	if err != nil {
		t.Fatalf("open L0 snapshot: %v", err)
	}
	if _, err := fc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 1, rc); err != nil {
		t.Fatalf("promote snapshot: %v", err)
	}
	_ = rc.Close()

	// Materialize a database, then fake a saved position far ahead of the
	// latest snapshot, as any L0 applies after the last snapshot would.
	outputPath := filepath.Join(t.TempDir(), "follower.db")
	if err := litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{
		OutputPath: outputPath,
	}); err != nil {
		t.Fatalf("bootstrap restore: %v", err)
	}
	if err := litestream.WriteTXIDFile(outputPath, 0x9999); err != nil {
		t.Fatal(err)
	}

	// Guard with a deadline: if validation regresses to accepting the
	// bogus position, follow would otherwise block forever.
	followCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	err = litestream.NewReplicaWithClient(nil, client).Restore(followCtx, litestream.RestoreOptions{
		OutputPath:     outputPath,
		Follow:         true,
		FollowInterval: 50 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected resume rejection, got nil (follow entered or deadline hit)")
	}
	if !errors.Is(err, litestream.ErrFollowResumeRejected) {
		t.Fatalf("expected ErrFollowResumeRejected, got: %v", err)
	}
}
