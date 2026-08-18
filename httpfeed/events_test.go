package httpfeed_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/benbjohnson/litestream/httpauth"
	"github.com/benbjohnson/litestream/httpfeed"
)

// positionData decodes an SSE position event data payload.
func positionData(t *testing.T, data string) (feedID, txid string) {
	t.Helper()
	var p struct {
		FeedID string `json:"feed_id"`
		TXID   string `json:"txid"`
	}
	if err := json.Unmarshal([]byte(data), &p); err != nil {
		t.Fatalf("decode position data %q: %v", data, err)
	}
	return p.FeedID, p.TXID
}

func TestServer_Events(t *testing.T) {
	t.Run("InitialPositionOnConnect", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 5, []byte("payload"))
		_, url := startServer(t, newConfig(noneFeed("db0", root)))
		feedID := metaFeedID(t, url, "db0")

		st := openSSE(t, url+"/v1/feeds/db0/events", nil)
		if got := st.resp.Header.Get("Content-Type"); got != "text/event-stream" {
			t.Fatalf("content-type=%q", got)
		}
		if got := st.resp.Header.Get("Cache-Control"); got != "no-store" {
			t.Fatalf("cache-control=%q", got)
		}
		if got := st.resp.Header.Get("X-Accel-Buffering"); got != "no" {
			t.Fatalf("x-accel-buffering=%q", got)
		}
		if got := st.resp.Header.Get("Litestream-Feed-Id"); got != feedID {
			t.Fatalf("feed id header=%q, want %q", got, feedID)
		}

		id, event, data := st.nextEvent(t, 5*time.Second)
		if event != "position" {
			t.Fatalf("event=%q, want position", event)
		}
		if want := feedID + ":0000000000000005"; id != want {
			t.Fatalf("id=%q, want %q", id, want)
		}
		gotFeed, gotTXID := positionData(t, data)
		if gotFeed != feedID || gotTXID != "0000000000000005" {
			t.Fatalf("data=%q", data)
		}
	})

	t.Run("EventAfterNewFile", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 5, []byte("payload"))
		config := newConfig(noneFeed("db0", root))
		config.HeartbeatEvery = 50 * time.Millisecond
		_, url := startServer(t, config)
		feedID := metaFeedID(t, url, "db0")

		st := openSSE(t, url+"/v1/feeds/db0/events?after=0000000000000005", nil)
		st.expectNoEvent(t, 300*time.Millisecond)

		// A position event is emitted only after the file is fully
		// published (renamed into place) and readable through the replica.
		writeLTX(t, root, 0, 6, 6, []byte("more"))

		id, event, data := st.nextEvent(t, 10*time.Second)
		if event != "position" {
			t.Fatalf("event=%q", event)
		}
		if want := feedID + ":0000000000000006"; id != want {
			t.Fatalf("id=%q, want %q", id, want)
		}
		if _, txid := positionData(t, data); txid != "0000000000000006" {
			t.Fatalf("data=%q", data)
		}
	})

	t.Run("Heartbeat", func(t *testing.T) {
		root := t.TempDir()
		config := newConfig(noneFeed("db0", root))
		config.HeartbeatEvery = 50 * time.Millisecond
		_, url := startServer(t, config)

		st := openSSE(t, url+"/v1/feeds/db0/events", nil)
		deadline := time.Now().Add(2 * time.Second)
		for {
			line, ok := st.nextLine(time.Until(deadline))
			if !ok {
				t.Fatal("timed out waiting for heartbeat")
			}
			if line == ":hb" {
				return
			}
		}
	})

	t.Run("AfterWinsOverLastEventID", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 5, []byte("payload"))
		config := newConfig(noneFeed("db0", root))
		config.HeartbeatEvery = 50 * time.Millisecond
		_, url := startServer(t, config)
		feedID := metaFeedID(t, url, "db0")

		// after says "seen everything"; Last-Event-ID says "seen nothing".
		// after must win: no initial event.
		st := openSSE(t, url+"/v1/feeds/db0/events?after=0000000000000005",
			map[string]string{"Last-Event-ID": feedID + ":0000000000000000"})
		st.expectNoEvent(t, 300*time.Millisecond)

		// after says "seen nothing"; Last-Event-ID says "seen everything".
		// after must win: initial event is emitted.
		st2 := openSSE(t, url+"/v1/feeds/db0/events?after=0000000000000000",
			map[string]string{"Last-Event-ID": feedID + ":0000000000000005"})
		_, event, data := st2.nextEvent(t, 5*time.Second)
		if event != "position" {
			t.Fatalf("event=%q", event)
		}
		if _, txid := positionData(t, data); txid != "0000000000000005" {
			t.Fatalf("data=%q", data)
		}
	})

	t.Run("LastEventIDResume", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 5, []byte("payload"))
		config := newConfig(noneFeed("db0", root))
		config.HeartbeatEvery = 50 * time.Millisecond
		_, url := startServer(t, config)
		feedID := metaFeedID(t, url, "db0")

		// A matching Last-Event-ID at the current position suppresses the
		// initial event when no after parameter is present.
		st := openSSE(t, url+"/v1/feeds/db0/events",
			map[string]string{"Last-Event-ID": feedID + ":0000000000000005"})
		st.expectNoEvent(t, 300*time.Millisecond)

		// A Last-Event-ID for a different feed identity is ignored.
		st2 := openSSE(t, url+"/v1/feeds/db0/events",
			map[string]string{"Last-Event-ID": strings.Repeat("f", 32) + ":0000000000000005"})
		_, event, _ := st2.nextEvent(t, 5*time.Second)
		if event != "position" {
			t.Fatalf("event=%q", event)
		}
	})

	t.Run("InvalidAfter", func(t *testing.T) {
		root := t.TempDir()
		_, url := startServer(t, newConfig(noneFeed("db0", root)))
		resp, body := httpGet(t, url+"/v1/feeds/db0/events?after=xyz")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status=%d body=%s, want 400", resp.StatusCode, body)
		}
	})

	t.Run("ConnectionCap503", func(t *testing.T) {
		root := t.TempDir()
		config := newConfig(noneFeed("db0", root))
		config.MaxEventConns = 1
		_, url := startServer(t, config)

		// First stream occupies the only slot (headers received implies
		// the subscription is registered).
		_ = openSSE(t, url+"/v1/feeds/db0/events", nil)

		resp, body := httpGet(t, url+"/v1/feeds/db0/events")
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status=%d body=%s, want 503", resp.StatusCode, body)
		}
		if resp.Header.Get("Litestream-Feed-Id") == "" {
			t.Fatal("missing feed id header on 503")
		}
		if msg := errorBody(t, body); msg == "" {
			t.Fatal("empty error message")
		}
	})

	t.Run("CloseDrainsStreams", func(t *testing.T) {
		root := t.TempDir()
		s, url := startServer(t, newConfig(noneFeed("db0", root)))
		st := openSSE(t, url+"/v1/feeds/db0/events", nil)

		done := make(chan error, 1)
		go func() { done <- s.Close() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("close: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("Close did not drain SSE stream in time")
		}

		// The stream must end once the server shuts down.
		deadline := time.Now().Add(3 * time.Second)
		for {
			if _, ok := <-st.lines; !ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("stream did not end after Close")
			}
		}
	})
}

func TestServer_Auth(t *testing.T) {
	const token = "hunter2-topsecret"
	digestPath := filepath.Join(t.TempDir(), "digests.json")
	sum := sha256.Sum256([]byte(token))
	if err := os.WriteFile(digestPath, fmt.Appendf(nil, `{"digests":[%q]}`, fmt.Sprintf("%x", sum)), 0o600); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(httpfeed.FeedConfig{
		Name:             "db0",
		ReplicaPath:      root,
		AuthMode:         httpauth.ModeBearer,
		TokenDigestsPath: digestPath,
	}))

	endpoints := []string{
		"/v1/feeds/db0/meta",
		"/v1/feeds/db0/ltx?level=0",
		"/v1/feeds/db0/ltx/0/0000000000000001-0000000000000002.ltx",
		"/v1/feeds/db0/events",
	}

	t.Run("MissingHeader", func(t *testing.T) {
		for _, path := range endpoints {
			resp, body := httpGet(t, url+path)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("path=%q status=%d body=%s, want 401", path, resp.StatusCode, body)
			}
			if got := resp.Header.Get("WWW-Authenticate"); got != "Bearer" {
				t.Fatalf("path=%q www-authenticate=%q", path, got)
			}
			if resp.Header.Get("Litestream-Feed-Id") == "" {
				t.Fatalf("path=%q missing feed id header on 401", path)
			}
			if msg := errorBody(t, body); strings.Contains(msg, token) {
				t.Fatal("error message leaks token")
			}
		}
	})

	t.Run("BadToken", func(t *testing.T) {
		resp, _ := doRequest(t, http.MethodGet, url+"/v1/feeds/db0/meta",
			map[string]string{"Authorization": "Bearer wrong-token"})
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status=%d, want 401", resp.StatusCode)
		}
	})

	t.Run("BadScheme", func(t *testing.T) {
		resp, _ := doRequest(t, http.MethodGet, url+"/v1/feeds/db0/meta",
			map[string]string{"Authorization": "Basic " + token})
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status=%d, want 401", resp.StatusCode)
		}
	})

	t.Run("GoodToken", func(t *testing.T) {
		auth := map[string]string{"Authorization": "Bearer " + token}
		for _, path := range endpoints[:3] {
			resp, body := doRequest(t, http.MethodGet, url+path, auth)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("path=%q status=%d body=%s", path, resp.StatusCode, body)
			}
		}
		// SSE with credentials connects and streams.
		st := openSSE(t, url+"/v1/feeds/db0/events", auth)
		_, event, _ := st.nextEvent(t, 5*time.Second)
		if event != "position" {
			t.Fatalf("event=%q", event)
		}
	})

	t.Run("NoneModeServes", func(t *testing.T) {
		root := t.TempDir()
		_, url := startServer(t, newConfig(noneFeed("db1", root)))
		resp, body := httpGet(t, url+"/v1/feeds/db1/meta")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
	})
}
