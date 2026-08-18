package httpfeed_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpfeed"
)

// testFeedID is the configured feed identity used by most tests.
const testFeedID = "test-feed-id-v1"

// newConfig returns a loopback config serving the given feeds.
func newConfig(feeds ...httpfeed.FeedConfig) httpfeed.Config {
	return httpfeed.Config{Addr: "127.0.0.1:0", Feeds: feeds}
}

// feedCfg returns a FeedConfig with the standard test identity.
func feedCfg(name, root string) httpfeed.FeedConfig {
	return httpfeed.FeedConfig{Name: name, ReplicaPath: root, FeedID: testFeedID}
}

// startServer starts a server and returns it with its base URL.
func startServer(tb testing.TB, config httpfeed.Config) (*httpfeed.Server, string) {
	tb.Helper()
	s, err := httpfeed.NewServer(config)
	if err != nil {
		tb.Fatalf("NewServer: %v", err)
	}
	if err := s.Start(context.Background()); err != nil {
		tb.Fatalf("Start: %v", err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s, "http://" + s.Addr()
}

// ltxData builds a minimal LTX file body: a valid header plus payload.
func ltxData(tb testing.TB, minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	tb.Helper()
	hdr := ltx.Header{
		Version:   ltx.Version,
		PageSize:  4096,
		Commit:    1,
		MinTXID:   minTXID,
		MaxTXID:   maxTXID,
		Timestamp: time.Now().UnixMilli(),
	}
	if minTXID != 1 {
		hdr.PreApplyChecksum = ltx.ChecksumFlag
	}
	b, err := hdr.MarshalBinary()
	if err != nil {
		tb.Fatalf("marshal ltx header: %v", err)
	}
	return append(b, payload...)
}

// writeLTX writes an LTX fixture through the file replica client and
// returns the exact file bytes.
func writeLTX(tb testing.TB, root string, level int, minTXID, maxTXID ltx.TXID, payload []byte) []byte {
	tb.Helper()
	data := ltxData(tb, minTXID, maxTXID, payload)
	c := file.NewReplicaClient(root)
	if _, err := c.WriteLTXFile(context.Background(), level, minTXID, maxTXID, bytes.NewReader(data)); err != nil {
		tb.Fatalf("write ltx fixture: %v", err)
	}
	return data
}

// doRequest performs a request and returns the response with its body read.
func doRequest(tb testing.TB, method, url string, header map[string]string) (*http.Response, []byte) {
	tb.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		tb.Fatalf("new request: %v", err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		tb.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		tb.Fatalf("read body: %v", err)
	}
	return resp, body
}

func httpGet(tb testing.TB, url string) (*http.Response, []byte) {
	tb.Helper()
	return doRequest(tb, http.MethodGet, url, nil)
}

// requireFeedIDHeader asserts the response carries the expected identity.
func requireFeedIDHeader(tb testing.TB, resp *http.Response, want string) {
	tb.Helper()
	if got := resp.Header.Get("Litestream-Feed-Id"); got != want {
		tb.Fatalf("Litestream-Feed-Id=%q, want %q", got, want)
	}
}

// errorBody decodes a {"error": ...} response body.
func errorBody(tb testing.TB, body []byte) string {
	tb.Helper()
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &e); err != nil {
		tb.Fatalf("decode error body %q: %v", body, err)
	}
	return e.Error
}

func TestNewServer_Validation(t *testing.T) {
	root := t.TempDir()

	for _, tt := range []struct {
		name    string
		config  httpfeed.Config
		wantErr string
	}{
		{
			name:   "OK",
			config: newConfig(feedCfg("db0", root)),
		},
		{
			name: "OKPathIdentity",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root, FeedID: "/var/lib/app/source.db",
			}),
		},
		{
			name:    "MissingFeedID",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root}),
			wantErr: "feed id required",
		},
		{
			name:    "BlankFeedID",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root, FeedID: "   "}),
			wantErr: "feed id required",
		},
		{
			name:    "ControlCharFeedID",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root, FeedID: "bad\nid"}),
			wantErr: "printable ASCII",
		},
		{
			name:    "NonASCIIFeedID",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root, FeedID: "id-é"}),
			wantErr: "printable ASCII",
		},
		{
			name:    "OversizedFeedID",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root, FeedID: strings.Repeat("a", 513)}),
			wantErr: "exceeds 512 bytes",
		},
		{
			name:    "BadFeedNameUppercase",
			config:  newConfig(feedCfg("DB0", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameLeadingDash",
			config:  newConfig(feedCfg("-db", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameEmpty",
			config:  newConfig(feedCfg("", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameTooLong",
			config:  newConfig(feedCfg(strings.Repeat("a", 65), root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "DuplicateFeedName",
			config:  newConfig(feedCfg("db0", root), feedCfg("db0", t.TempDir())),
			wantErr: "duplicate feed name",
		},
		{
			name:    "MissingReplicaPath",
			config:  newConfig(feedCfg("db0", "")),
			wantErr: "replica path required",
		},
		{
			name:    "NoFeeds",
			config:  newConfig(),
			wantErr: "at least one feed required",
		},
		{
			name:    "EmptyAddr",
			config:  httpfeed.Config{Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)}},
			wantErr: "listen address required",
		},
		{
			name:    "WildcardPortOnly",
			config:  httpfeed.Config{Addr: ":8080", Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name:    "WildcardIPv4",
			config:  httpfeed.Config{Addr: "0.0.0.0:8080", Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name:    "WildcardIPv6",
			config:  httpfeed.Config{Addr: "[::]:8080", Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name: "WildcardAllowedExplicitly",
			config: httpfeed.Config{
				Addr: "0.0.0.0:8080", AllowPublicBind: true,
				Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)},
			},
		},
		{
			name:    "MissingPort",
			config:  httpfeed.Config{Addr: "127.0.0.1", Feeds: []httpfeed.FeedConfig{feedCfg("db0", root)}},
			wantErr: "invalid listen address",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := httpfeed.NewServer(tt.config)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.wantErr)
			} else if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantErr)
			}
		})
	}
}

// TestServer_FeedIDOnEveryResponse verifies that the configured identity is
// stamped on every recognized-feed response — success and error alike — and
// that no identity file is ever created in the replica root.
func TestServer_FeedIDOnEveryResponse(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(feedCfg("db0", root)))

	for _, tt := range []struct {
		name       string
		path       string
		wantStatus int
	}{
		{"Meta", "/v1/feeds/db0/meta", http.StatusOK},
		{"List", "/v1/feeds/db0/ltx?level=0", http.StatusOK},
		{"File", "/v1/feeds/db0/ltx/0/0000000000000001-0000000000000002.ltx", http.StatusOK},
		{"PositionImmediate", "/v1/feeds/db0/position?after=0&timeout=1s", http.StatusOK},
		{"PositionTimeout", "/v1/feeds/db0/position?after=ffffffff&timeout=10ms", http.StatusNoContent},
		{"BadRequest", "/v1/feeds/db0/ltx?level=abc", http.StatusBadRequest},
		{"KnownFeed404", "/v1/feeds/db0/foo", http.StatusNotFound},
		{"MissingFile404", "/v1/feeds/db0/ltx/0/0000000000000005-0000000000000006.ltx", http.StatusNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, body := httpGet(t, url+tt.path)
			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status=%d body=%s, want %d", resp.StatusCode, body, tt.wantStatus)
			}
			requireFeedIDHeader(t, resp, testFeedID)
		})
	}

	// The server generates and persists no identity state.
	if _, err := os.Stat(filepath.Join(root, "feed-id")); !os.IsNotExist(err) {
		t.Fatalf("feed-id file must not exist, stat err=%v", err)
	}
}

func TestServer_Meta(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 5, []byte("payload"))

	_, url := startServer(t, newConfig(feedCfg("db0", root)))

	resp, body := httpGet(t, url+"/v1/feeds/db0/meta")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("content-type=%q", got)
	}
	requireFeedIDHeader(t, resp, testFeedID)

	var m struct {
		TXID string `json:"txid"`
		Now  string `json:"now"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("decode meta: %v", err)
	}
	if m.TXID != "0000000000000005" {
		t.Fatalf("txid=%q, want 0000000000000005", m.TXID)
	}
	if _, err := time.Parse(time.RFC3339Nano, m.Now); err != nil {
		t.Fatalf("now=%q is not RFC3339: %v", m.Now, err)
	}
	// The identity lives in the header only, not the body.
	if bytes.Contains(body, []byte("feed_id")) {
		t.Fatalf("meta body must not contain feed_id: %s", body)
	}

	t.Run("EmptyFeed", func(t *testing.T) {
		root := t.TempDir()
		_, url := startServer(t, newConfig(feedCfg("db1", root)))
		resp, body := httpGet(t, url+"/v1/feeds/db1/meta")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		var m struct {
			TXID string `json:"txid"`
		}
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		if m.TXID != "0000000000000000" {
			t.Fatalf("txid=%q, want zero", m.TXID)
		}
	})
}

func TestServer_Position(t *testing.T) {
	t.Run("Immediate", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 3, []byte("data"))
		_, url := startServer(t, newConfig(feedCfg("db0", root)))

		resp, body := httpGet(t, url+"/v1/feeds/db0/position?after=2&timeout=30s")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		requireFeedIDHeader(t, resp, testFeedID)
		if got := resp.Header.Get("Content-Type"); got != "text/plain" {
			t.Fatalf("content-type=%q", got)
		}
		if got := resp.Header.Get("Cache-Control"); got != "no-store" {
			t.Fatalf("cache-control=%q", got)
		}
		if string(body) != "3\n" {
			t.Fatalf("body=%q, want %q", body, "3\n")
		}
	})

	t.Run("MissingAfterIsZero", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 1, []byte("data"))
		_, url := startServer(t, newConfig(feedCfg("db0", root)))

		resp, body := httpGet(t, url+"/v1/feeds/db0/position?timeout=1s")
		if resp.StatusCode != http.StatusOK || string(body) != "1\n" {
			t.Fatalf("status=%d body=%q, want 200 %q", resp.StatusCode, body, "1\n")
		}
	})

	t.Run("Timeout204", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 3, []byte("data"))
		_, url := startServer(t, newConfig(feedCfg("db0", root)))

		resp, body := httpGet(t, url+"/v1/feeds/db0/position?after=3&timeout=50ms")
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("status=%d body=%s, want 204", resp.StatusCode, body)
		}
		requireFeedIDHeader(t, resp, testFeedID)
		if len(body) != 0 {
			t.Fatalf("204 body must be empty, got %q", body)
		}
	})

	t.Run("BlocksUntilPublish", func(t *testing.T) {
		root := t.TempDir()
		writeLTX(t, root, 0, 1, 1, []byte("data"))
		_, url := startServer(t, newConfig(feedCfg("db0", root)))

		done := make(chan struct{})
		var resp *http.Response
		var body []byte
		go func() {
			defer close(done)
			resp, body = httpGet(t, url+"/v1/feeds/db0/position?after=1&timeout=30s")
		}()

		// Publish a new LTX file while the poll is parked; the server's
		// refresh tick must wake it.
		time.Sleep(100 * time.Millisecond)
		writeLTX(t, root, 0, 2, 2, []byte("more"))

		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Fatal("long-poll did not wake after publish")
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status=%d body=%s", resp.StatusCode, body)
		}
		if string(body) != "2\n" {
			t.Fatalf("body=%q, want %q", body, "2\n")
		}
	})

	t.Run("InvalidParams", func(t *testing.T) {
		root := t.TempDir()
		_, url := startServer(t, newConfig(feedCfg("db0", root)))

		for _, qs := range []string{
			"?after=xyz&timeout=1s",
			"?after=-1&timeout=1s",
			"?after=1ffffffffffffffff&timeout=1s", // overflow
			"?after=1&timeout=abc",
			"?after=1&timeout=-5s",
		} {
			resp, body := httpGet(t, url+"/v1/feeds/db0/position"+qs)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("qs=%q status=%d body=%s, want 400", qs, resp.StatusCode, body)
			}
			requireFeedIDHeader(t, resp, testFeedID)
			if msg := errorBody(t, body); msg == "" {
				t.Fatalf("qs=%q: empty error message", qs)
			}
		}
	})

	t.Run("WaiterCap503", func(t *testing.T) {
		root := t.TempDir()
		config := newConfig(feedCfg("db0", root))
		config.MaxPollWaiters = 1
		_, url := startServer(t, config)

		// Two concurrent blocking polls compete for the single slot: one
		// parks until its 2s timeout (204), the other must be refused
		// immediately with 503, identity intact on both.
		type result struct {
			status int
			feedID string
		}
		results := make(chan result, 2)
		for i := 0; i < 2; i++ {
			go func() {
				resp, err := http.Get(url + "/v1/feeds/db0/position?after=ffffffff&timeout=2s")
				if err != nil {
					results <- result{status: -1}
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				results <- result{status: resp.StatusCode, feedID: resp.Header.Get("Litestream-Feed-Id")}
			}()
		}

		a, b := <-results, <-results
		statuses := []int{a.status, b.status}
		if !((statuses[0] == http.StatusServiceUnavailable && statuses[1] == http.StatusNoContent) ||
			(statuses[0] == http.StatusNoContent && statuses[1] == http.StatusServiceUnavailable)) {
			t.Fatalf("statuses=%v, want one 503 and one 204", statuses)
		}
		if a.feedID != testFeedID || b.feedID != testFeedID {
			t.Fatalf("feed ids=%q,%q, want %q on both", a.feedID, b.feedID, testFeedID)
		}
	})
}

func TestServer_Routing(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(feedCfg("db0", root)))

	for _, tt := range []struct {
		name string
		path string
	}{
		{"UnknownFeed", "/v1/feeds/other/meta"},
		{"UppercaseFeed", "/v1/feeds/DB0/meta"},
		{"FeedRootOnly", "/v1/feeds/db0"},
		{"TrailingSlash", "/v1/feeds/db0/meta/"},
		{"NestedEmptySegment", "/v1/feeds/db0//meta"},
		{"UnknownEndpoint", "/v1/feeds/db0/foo"},
		{"Events", "/v1/feeds/db0/events"}, // SSE endpoint no longer exists
		{"OutsidePrefix", "/v1/other/db0/meta"},
		{"DotDotFeed", "/v1/feeds/../feeds/db0/meta"},
		{"DotDotFile", "/v1/feeds/db0/ltx/0/../../../secret"},
		{"EncodedDotDotFile", "/v1/feeds/db0/ltx/0/%2e%2e/secret"},
		{"EncodedSlashFile", "/v1/feeds/db0/ltx/0/..%2fsecret"},
		{"EncodedDotDotFeed", "/v1/feeds/%2e%2e/meta"},
		{"ExtraSegments", "/v1/feeds/db0/ltx/0/extra/0000000000000001-0000000000000002.ltx"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp, body := httpGet(t, url+tt.path)
			if resp.StatusCode != http.StatusNotFound {
				t.Fatalf("status=%d body=%s, want 404", resp.StatusCode, body)
			}
			if got := resp.Header.Get("Content-Type"); got != "application/json" {
				t.Fatalf("content-type=%q", got)
			}
			if msg := errorBody(t, body); msg == "" {
				t.Fatal("empty error message")
			}
			if strings.Contains(string(body), root) {
				t.Fatalf("error body leaks filesystem path: %s", body)
			}
		})
	}
}

func TestServer_MethodNotAllowed(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(feedCfg("db0", root)))

	paths := []string{
		"/v1/feeds/db0/meta",
		"/v1/feeds/db0/ltx?level=0",
		"/v1/feeds/db0/ltx/0/0000000000000001-0000000000000002.ltx",
		"/v1/feeds/db0/position?after=0&timeout=1s",
	}
	for _, path := range paths {
		// HEAD support is removed along with ETag/304 handling.
		for _, method := range []string{http.MethodHead, http.MethodPost, http.MethodPut, http.MethodDelete} {
			t.Run(method+" "+path, func(t *testing.T) {
				resp, _ := doRequest(t, method, url+path, nil)
				if resp.StatusCode != http.StatusMethodNotAllowed {
					t.Fatalf("status=%d, want 405", resp.StatusCode)
				}
				if got := resp.Header.Get("Allow"); got != "GET" {
					t.Fatalf("Allow=%q, want GET", got)
				}
				requireFeedIDHeader(t, resp, testFeedID)
			})
		}
	}
}
