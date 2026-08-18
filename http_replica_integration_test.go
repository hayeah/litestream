package litestream_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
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
// litestream.Replica's follow loop, its ErrFeedIdentity exit, and
// follow-resume across follower restarts.

// httpFeedName is the feed name used by these tests.
const httpFeedName = "testfeed"

// integrationFeedID is the configured feed identity used by these tests.
const integrationFeedID = "integration-feed-v1"

// replacedFeedID simulates a deliberate history replacement: the operator
// configures a new identity on the serving side.
const replacedFeedID = "integration-feed-v2"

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

	// FeedID is the identity the server is configured with.
	FeedID string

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
		FeedID:     integrationFeedID,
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

// StartServer starts a feed server over the replica directory using the
// fixture's current FeedID. The first start binds an ephemeral port and
// remembers it, so a later restart comes back on the same address and
// existing clients keep their base URL.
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
			FeedID:      h.FeedID,
		}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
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
		Auth:         "none",
		PollInterval: 100 * time.Millisecond,
	}
	if configure != nil {
		configure(&config)
	}

	c, err := httpreplica.NewReplicaClient(config)
	if err != nil {
		h.tb.Fatalf("new http replica client: %v", err)
	}
	// Mirrors what the restore command does: verify or pin the feed
	// identity before any follow loop starts.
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

// startFollow begins a follow-mode restore into outputPath (which may hold
// an earlier materialization to resume). The follow context is always
// cancelled during cleanup, so a failing test never leaks the goroutine.
func startFollow(tb testing.TB, client litestream.ReplicaClient, outputPath string) *follower {
	tb.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	tb.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() {
		errCh <- litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{
			OutputPath:     outputPath,
			Follow:         true,
			FollowInterval: 100 * time.Millisecond,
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
// applies transactions committed after the bootstrap, driven by the
// position long-poll.
func TestHTTPReplica_Follow(t *testing.T) {
	h := newHTTPFeedTest(t)
	client := h.NewClient(nil)

	f := startFollow(t, client, filepath.Join(t.TempDir(), "follower.db"))
	waitForBootstrap(t, f.OutputPath)

	for i, value := range []string{"follow-1", "follow-2"} {
		h.Exec(`INSERT INTO t VALUES (?, ?)`, i+2, value)
		h.Sync()
		waitForValue(t, f.OutputPath, value)
	}

	f.RequireCleanShutdown(t)

	// The follower persists replication position, not identity: the -txid
	// sidecar exists and nothing else was created next to the database.
	if _, err := os.Stat(f.OutputPath + "-txid"); err != nil {
		t.Fatalf("txid sidecar: %v", err)
	}
	for _, suffix := range []string{"-feed", ".stale"} {
		if _, err := os.Stat(f.OutputPath + suffix); !os.IsNotExist(err) {
			t.Fatalf("unexpected %s file (stat err=%v)", suffix, err)
		}
	}
}

// TestHTTPReplica_Follow_NotifyDisabled verifies that convergence does not
// depend on the position long-poll: with notifications turned off, the
// follower's periodic reconciliation alone still catches up. Correctness is
// owned by reconciliation; the long-poll only reduces latency.
func TestHTTPReplica_Follow_NotifyDisabled(t *testing.T) {
	h := newHTTPFeedTest(t)

	disabled := false
	client := h.NewClient(func(c *httpreplica.Config) { c.Notify = &disabled })

	f := startFollow(t, client, filepath.Join(t.TempDir(), "follower.db"))
	waitForBootstrap(t, f.OutputPath)

	h.Exec(`INSERT INTO t VALUES (2, 'poll-only')`)
	h.Sync()
	waitForValue(t, f.OutputPath, "poll-only")

	f.RequireCleanShutdown(t)
}

// TestHTTPReplica_Follow_PositionEndpointUnavailable verifies that a
// follower whose position long-polls fail at the transport level still
// converges at the reconcile interval, without a tight loop and without a
// spurious identity error.
func TestHTTPReplica_Follow_PositionEndpointUnavailable(t *testing.T) {
	h := newHTTPFeedTest(t)

	client := h.NewClient(func(c *httpreplica.Config) {
		c.HTTPClient = &http.Client{Transport: &failPositionTransport{}}
	})

	f := startFollow(t, client, filepath.Join(t.TempDir(), "follower.db"))
	waitForBootstrap(t, f.OutputPath)

	h.Exec(`INSERT INTO t VALUES (2, 'no-longpoll')`)
	h.Sync()
	waitForValue(t, f.OutputPath, "no-longpoll")

	f.RequireCleanShutdown(t)
}

// failPositionTransport fails every position long-poll at the transport
// level while passing all other requests through.
type failPositionTransport struct{}

func (failPositionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.URL.Path, "/position") {
		return nil, errors.New("position endpoint unavailable (injected)")
	}
	return http.DefaultTransport.RoundTrip(r)
}

// TestHTTPReplica_Follow_FeedIdentityChange verifies that an identity change
// on the serving side stops the follower instead of letting it mix
// histories: the follow loop must return an error satisfying
// errors.Is(err, litestream.ErrFeedIdentity), and the local database and
// -txid sidecar must remain untouched.
func TestHTTPReplica_Follow_FeedIdentityChange(t *testing.T) {
	h := newHTTPFeedTest(t)
	client := h.NewClient(nil)

	if pinned := client.FeedID(); pinned != integrationFeedID {
		t.Fatalf("client pinned %q, want %q", pinned, integrationFeedID)
	}

	f := startFollow(t, client, filepath.Join(t.TempDir(), "follower.db"))
	waitForBootstrap(t, f.OutputPath)
	waitForValue(t, f.OutputPath, "initial")

	dbBefore, err := os.ReadFile(f.OutputPath)
	if err != nil {
		t.Fatal(err)
	}
	txidBefore, err := os.ReadFile(f.OutputPath + "-txid")
	if err != nil {
		t.Fatal(err)
	}

	// Replace the served identity and bring the feed back on the same
	// address, so the client keeps its base URL and its pinned identity.
	// The follower must fail on its next response or long-poll return.
	h.StopServer()
	h.FeedID = replacedFeedID
	h.StartServer()

	select {
	case err := <-f.Err:
		if err == nil {
			t.Fatal("follow returned nil after the feed identity changed")
		}
		if !errors.Is(err, litestream.ErrFeedIdentity) {
			t.Fatalf("follow error %v does not satisfy errors.Is(err, litestream.ErrFeedIdentity)", err)
		}
		var fe *litestream.FeedIdentityError
		if !errors.As(err, &fe) {
			t.Fatalf("follow error %v is not a *litestream.FeedIdentityError", err)
		}
		if fe.Expected != integrationFeedID || fe.Received != replacedFeedID {
			t.Fatalf("FeedIdentityError=%+v, want expected=%q received=%q", fe, integrationFeedID, replacedFeedID)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("follow did not stop after the feed identity changed")
	}

	// No failure deletes, renames, replaces, or rebuilds the follower.
	dbAfter, err := os.ReadFile(f.OutputPath)
	if err != nil {
		t.Fatalf("follower database gone after identity error: %v", err)
	}
	if len(dbAfter) != len(dbBefore) {
		t.Fatalf("follower database changed after identity error: %d -> %d bytes", len(dbBefore), len(dbAfter))
	}
	txidAfter, err := os.ReadFile(f.OutputPath + "-txid")
	if err != nil {
		t.Fatalf("txid sidecar gone after identity error: %v", err)
	}
	if string(txidAfter) != string(txidBefore) {
		t.Fatalf("txid sidecar changed after identity error: %q -> %q", txidBefore, txidAfter)
	}
	if _, err := os.Stat(f.OutputPath + ".stale"); !os.IsNotExist(err) {
		t.Fatalf("stale rotation must not exist (stat err=%v)", err)
	}
}

// TestHTTPReplica_Follow_RestartResumes verifies that an ordinary follower
// restart after L0 applies resumes cleanly over HTTP. The replica holds a
// promoted snapshot whose TXID range the follower's saved position runs
// ahead of — exactly the state that upstream issue #1385 wrongly rejected —
// so a successful resume here proves the fixed validation under the HTTP
// transport, with no rebootstrap machinery involved.
func TestHTTPReplica_Follow_RestartResumes(t *testing.T) {
	h := newHTTPFeedTest(t)
	ctx := context.Background()

	// Promote the initial snapshot to the snapshot level, as periodic
	// snapshot compaction does in any long-running replica. Resume
	// validation compares the saved position against this level.
	fc := file.NewReplicaClient(h.ReplicaDir)
	rc, err := fc.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
	if err != nil {
		t.Fatalf("open L0 snapshot: %v", err)
	}
	if _, err := fc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 1, rc); err != nil {
		t.Fatalf("promote snapshot: %v", err)
	}
	_ = rc.Close()

	outputPath := filepath.Join(t.TempDir(), "follower.db")

	// First follower incarnation: bootstrap and apply L0 transactions,
	// advancing the saved position beyond the promoted snapshot.
	client := h.NewClient(nil)
	f := startFollow(t, client, outputPath)
	waitForBootstrap(t, outputPath)
	h.Exec(`INSERT INTO t VALUES (2, 'before-restart')`)
	h.Sync()
	waitForValue(t, outputPath, "before-restart")
	f.RequireCleanShutdown(t)

	txid, err := litestream.ReadTXIDFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	if txid <= 1 {
		t.Fatalf("saved txid=%s must run ahead of the snapshot", txid)
	}

	// Second incarnation: a fresh client and follow loop over the same
	// materialization must resume — not reject, not re-download.
	client2 := h.NewClient(nil)
	f2 := startFollow(t, client2, outputPath)

	h.Exec(`INSERT INTO t VALUES (3, 'after-restart')`)
	h.Sync()
	waitForValue(t, outputPath, "after-restart")

	select {
	case err := <-f2.Err:
		t.Fatalf("follow exited instead of resuming: %v", err)
	default:
	}
	f2.RequireCleanShutdown(t)
}

// TestHTTPReplica_Follow_ResumeBeyondHistory verifies that a saved position
// beyond all available history — what a same-path history replacement looks
// like under default identity — is a hard error that preserves the local
// files and triggers no automatic bootstrap.
func TestHTTPReplica_Follow_ResumeBeyondHistory(t *testing.T) {
	h := newHTTPFeedTest(t)
	ctx := context.Background()

	// Resume validation compares against the snapshot level; promote the
	// L0 snapshot there.
	fc := file.NewReplicaClient(h.ReplicaDir)
	rc, err := fc.OpenLTXFile(ctx, 0, 1, 1, 0, 0)
	if err != nil {
		t.Fatalf("open L0 snapshot: %v", err)
	}
	if _, err := fc.WriteLTXFile(ctx, litestream.SnapshotLevel, 1, 1, rc); err != nil {
		t.Fatalf("promote snapshot: %v", err)
	}
	_ = rc.Close()

	client := h.NewClient(nil)

	// Materialize a database, then fake a saved position far beyond all
	// available history.
	outputPath := filepath.Join(t.TempDir(), "follower.db")
	if err := litestream.NewReplicaWithClient(nil, client).Restore(ctx, litestream.RestoreOptions{
		OutputPath: outputPath,
	}); err != nil {
		t.Fatalf("bootstrap restore: %v", err)
	}
	if err := litestream.WriteTXIDFile(outputPath, 0x9999); err != nil {
		t.Fatal(err)
	}
	dbBefore, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}

	// Guard with a deadline: if validation regresses to accepting the
	// bogus position, follow would otherwise block forever.
	followCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	err = litestream.NewReplicaWithClient(nil, client).Restore(followCtx, litestream.RestoreOptions{
		OutputPath:     outputPath,
		Follow:         true,
		FollowInterval: 100 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("expected resume rejection, got nil (follow entered or deadline hit)")
	}
	if !strings.Contains(err.Error(), "ahead of the replica's latest TXID") {
		t.Fatalf("expected beyond-history rejection, got: %v", err)
	}

	// The rejection preserves the database and sidecar untouched.
	dbAfter, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("database gone after resume rejection: %v", err)
	}
	if string(dbAfter) != string(dbBefore) {
		t.Fatal("database changed after resume rejection")
	}
	txid, err := litestream.ReadTXIDFile(outputPath)
	if err != nil {
		t.Fatal(err)
	}
	if txid != 0x9999 {
		t.Fatalf("txid sidecar changed to %s after resume rejection", txid)
	}
	if _, err := os.Stat(outputPath + ".stale"); !os.IsNotExist(err) {
		t.Fatalf("stale rotation must not exist (stat err=%v)", err)
	}
}
