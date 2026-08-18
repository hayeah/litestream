package httpreplica

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/httpauth"
)

// writeSSEPosition writes one position event frame and flushes it.
func writeSSEPosition(w http.ResponseWriter, feedID string, txid ltx.TXID) {
	fmt.Fprintf(w, "id: %s:%s\nevent: position\ndata: {\"feed_id\":%q,\"txid\":%q}\n\n",
		feedID, txid.String(), feedID, txid.String())
	w.(http.Flusher).Flush()
}

func sseHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
}

// recvPosition receives one position or fails the test after timeout.
func recvPosition(t *testing.T, ch <-chan litestream.Position, timeout time.Duration) litestream.Position {
	t.Helper()
	select {
	case pos, ok := <-ch:
		if !ok {
			t.Fatal("position channel closed unexpectedly")
		}
		return pos
	case <-time.After(timeout):
		t.Fatal("timed out waiting for position")
	}
	panic("unreachable")
}

// assertClosed asserts that the channel closes (draining pending values)
// within timeout.
func assertClosed(t *testing.T, ch <-chan litestream.Position, timeout time.Duration) {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for channel close")
		}
	}
}

func TestPositions_DeliversEvents(t *testing.T) {
	proceed := make(chan struct{})
	var gotAccept, gotAfter atomic.Value

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case feedPath + "/meta":
			writeMeta(w, testFeedID, 5)
		case feedPath + "/events":
			gotAccept.Store(r.Header.Get("Accept"))
			gotAfter.Store(r.URL.Query().Get("after"))

			// The notifier must not verify feed identity: serve a
			// different feed id header on the SSE response.
			w.Header().Set(FeedIDHeader, otherFeedID)
			sseHeaders(w)
			writeSSEPosition(w, testFeedID, 5)
			<-proceed
			writeSSEPosition(w, testFeedID, 6)
			<-r.Context().Done()
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := c.Positions(ctx, func() ltx.TXID { return 0 })

	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 5 || pos.FeedID != testFeedID {
		t.Fatalf("pos=%+v, want txid=5", pos)
	}
	close(proceed)
	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 6 {
		t.Fatalf("pos=%+v, want txid=6", pos)
	}

	if got := gotAccept.Load(); got != "text/event-stream" {
		t.Fatalf("Accept=%v, want text/event-stream", got)
	}
	if got := gotAfter.Load(); got != "0000000000000000" {
		t.Fatalf("after=%v, want 0000000000000000", got)
	}

	cancel()
	assertClosed(t, ch, 2*time.Second)
}

func TestPositions_Coalescing(t *testing.T) {
	sent := make(chan struct{})
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		// Burst without giving the receiver a chance to drain: the
		// buffered(1) channel keeps the first and drops the rest.
		writeSSEPosition(w, testFeedID, 1)
		writeSSEPosition(w, testFeedID, 2)
		writeSSEPosition(w, testFeedID, 3)
		close(sent)
		<-r.Context().Done()
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := c.Positions(ctx, func() ltx.TXID { return 0 })

	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("server did not finish burst; client blocked it?")
	}
	// Allow the client to parse the whole burst before draining.
	time.Sleep(100 * time.Millisecond)

	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 1 {
		t.Fatalf("pos=%+v, want first event txid=1", pos)
	}
	select {
	case pos, ok := <-ch:
		if ok {
			t.Fatalf("expected coalesced (dropped) events, got %+v", pos)
		}
		t.Fatal("channel closed unexpectedly")
	case <-time.After(50 * time.Millisecond):
		// Dropped as expected.
	}
}

func TestPositions_ReconnectUsesAfter(t *testing.T) {
	var mu sync.Mutex
	var afters []string
	conns := make(chan int, 16)

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		afters = append(afters, r.URL.Query().Get("after"))
		n := len(afters)
		mu.Unlock()
		conns <- n

		sseHeaders(w)
		if n == 1 {
			writeSSEPosition(w, testFeedID, 5)
			return // drop the stream after the first event
		}
		<-r.Context().Done()
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var applied atomic.Uint64
	ch := c.Positions(ctx, func() ltx.TXID { return ltx.TXID(applied.Load()) })

	// Receive the first event and record it as applied, as follow() does.
	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 5 {
		t.Fatalf("pos=%+v, want txid=5", pos)
	}
	applied.Store(5)

	// Wait for the reconnect; after() must be re-consulted.
	deadline := time.After(2 * time.Second)
	for {
		select {
		case n := <-conns:
			if n < 2 {
				continue
			}
			mu.Lock()
			defer mu.Unlock()
			if afters[0] != "0000000000000000" {
				t.Fatalf("first after=%q, want 0000000000000000", afters[0])
			}
			if afters[1] != "0000000000000005" {
				t.Fatalf("reconnect after=%q, want 0000000000000005", afters[1])
			}
			return
		case <-deadline:
			t.Fatal("timed out waiting for reconnect")
		}
	}
}

func TestPositions_ClosesOnContextCancel(t *testing.T) {
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		<-r.Context().Done()
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	ctx, cancel := context.WithCancel(context.Background())

	ch := c.Positions(ctx, func() ltx.TXID { return 0 })
	time.Sleep(50 * time.Millisecond) // let the stream connect
	cancel()
	assertClosed(t, ch, 2*time.Second)
}

func TestPositions_EventStreamDisabled(t *testing.T) {
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request: %s", r.URL)
	})

	cfg := noneConfig(s.feedURL())
	cfg.EventStream = boolPtr(false)
	c := newTestClient(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	ch := c.Positions(ctx, func() ltx.TXID { return 0 })

	select {
	case pos, ok := <-ch:
		t.Fatalf("unexpected receive: %+v ok=%v", pos, ok)
	case <-time.After(50 * time.Millisecond):
	}
	if got := s.requests.Load(); got != 0 {
		t.Fatalf("server saw %d requests, want 0", got)
	}

	cancel()
	assertClosed(t, ch, 2*time.Second)
}

func TestPositions_EventsEndpointMissing(t *testing.T) {
	var eventsN atomic.Int64
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		eventsN.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error": "unknown endpoint"}`))
	})

	cfg := noneConfig(s.feedURL())
	cfg.PollInterval = 20 * time.Millisecond // retry cadence for the degrade path
	c := newTestClient(t, cfg)

	var buf bytes.Buffer
	var bufMu sync.Mutex
	c.SetLogger(slog.New(slog.NewTextHandler(&lockedWriter{mu: &bufMu, buf: &buf}, nil)))

	ctx, cancel := context.WithCancel(context.Background())
	ch := c.Positions(ctx, func() ltx.TXID { return 0 })

	// Degrades to no notifications but keeps retrying occasionally.
	time.Sleep(150 * time.Millisecond)
	select {
	case pos, ok := <-ch:
		t.Fatalf("unexpected receive: %+v ok=%v", pos, ok)
	default:
	}
	if got := eventsN.Load(); got < 2 {
		t.Fatalf("events requests=%d, want >=2 (degrade path retries)", got)
	}

	cancel()
	assertClosed(t, ch, 2*time.Second)

	bufMu.Lock()
	defer bufMu.Unlock()
	if got := strings.Count(buf.String(), "events endpoint unavailable"); got != 1 {
		t.Fatalf("unavailable logged %d times, want exactly 1; log:\n%s", got, buf.String())
	}
}

type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestPositions_ToleratesMalformedStream(t *testing.T) {
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		sseHeaders(w)
		f := w.(http.Flusher)

		// Comment heartbeat, unknown fields, unknown event types,
		// malformed JSON, field lines without colons, and CRLF endings —
		// all must be tolerated without breaking the stream.
		fmt.Fprint(w, ":hb\n")
		fmt.Fprint(w, "retry: 1000\n\n")
		fmt.Fprint(w, "garbage-line-without-colon\n\n")
		fmt.Fprint(w, "event: position\ndata: {not json}\n\n")
		fmt.Fprint(w, "event: bogus\ndata: {\"feed_id\":\"x\",\"txid\":\"0000000000000063\"}\n\n")
		f.Flush()

		// Valid event with CRLF line endings.
		fmt.Fprintf(w, "event: position\r\ndata: {\"feed_id\":%q,\"txid\":\"0000000000000007\"}\r\n\r\n", testFeedID)
		f.Flush()

		<-r.Context().Done()
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := c.Positions(ctx, func() ltx.TXID { return 0 })

	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 7 {
		t.Fatalf("pos=%+v, want txid=7 from the valid event", pos)
	}
}

func TestPositions_BearerAuth(t *testing.T) {
	const token = "sse-secret"
	var gotAuth atomic.Value

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		sseHeaders(w)
		writeSSEPosition(w, testFeedID, 9)
		<-r.Context().Done()
	})

	c := newTestClient(t, Config{URL: s.feedURL(), AuthMode: httpauth.ModeBearer, BearerToken: token})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := c.Positions(ctx, func() ltx.TXID { return 0 })
	if pos := recvPosition(t, ch, 2*time.Second); pos.TXID != 9 {
		t.Fatalf("pos=%+v, want txid=9", pos)
	}
	if got, want := gotAuth.Load(), "Bearer "+token; got != want {
		t.Fatalf("Authorization=%v, want %q", got, want)
	}
}
