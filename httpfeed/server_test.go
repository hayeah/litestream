package httpfeed_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpauth"
	"github.com/benbjohnson/litestream/httpfeed"
)

// newConfig returns a loopback config serving the given feeds.
func newConfig(feeds ...httpfeed.FeedConfig) httpfeed.Config {
	return httpfeed.Config{Addr: "127.0.0.1:0", Feeds: feeds}
}

// noneFeed returns a FeedConfig with auth mode "none".
func noneFeed(name, root string) httpfeed.FeedConfig {
	return httpfeed.FeedConfig{Name: name, ReplicaPath: root, AuthMode: httpauth.ModeNone}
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

// metaFeedID fetches the feed identity via the meta endpoint.
func metaFeedID(tb testing.TB, baseURL, feed string) string {
	tb.Helper()
	resp, body := httpGet(tb, baseURL+"/v1/feeds/"+feed+"/meta")
	if resp.StatusCode != http.StatusOK {
		tb.Fatalf("meta status=%d body=%s", resp.StatusCode, body)
	}
	var m struct {
		FeedID string `json:"feed_id"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		tb.Fatalf("decode meta: %v", err)
	}
	return m.FeedID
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

	digestPath := filepath.Join(t.TempDir(), "digests.json")
	sum := sha256.Sum256([]byte("s3cret"))
	if err := os.WriteFile(digestPath, fmt.Appendf(nil, `{"digests":[%q]}`, fmt.Sprintf("%x", sum)), 0o600); err != nil {
		t.Fatal(err)
	}
	badDigestPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badDigestPath, []byte(`{"digests":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name    string
		config  httpfeed.Config
		wantErr string
	}{
		{
			name:   "OK",
			config: newConfig(noneFeed("db0", root)),
		},
		{
			name: "OKBearer",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root,
				AuthMode: httpauth.ModeBearer, TokenDigestsPath: digestPath,
			}),
		},
		{
			name:    "MissingAuthMode",
			config:  newConfig(httpfeed.FeedConfig{Name: "db0", ReplicaPath: root}),
			wantErr: "auth mode required",
		},
		{
			name: "InvalidAuthMode",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root, AuthMode: httpauth.Mode("basic"),
			}),
			wantErr: "invalid auth mode",
		},
		{
			name:    "BadFeedNameUppercase",
			config:  newConfig(noneFeed("DB0", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameLeadingDash",
			config:  newConfig(noneFeed("-db", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameEmpty",
			config:  newConfig(noneFeed("", root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "BadFeedNameTooLong",
			config:  newConfig(noneFeed(strings.Repeat("a", 65), root)),
			wantErr: "invalid feed name",
		},
		{
			name:    "DuplicateFeedName",
			config:  newConfig(noneFeed("db0", root), noneFeed("db0", t.TempDir())),
			wantErr: "duplicate feed name",
		},
		{
			name:    "MissingReplicaPath",
			config:  newConfig(noneFeed("db0", "")),
			wantErr: "replica path required",
		},
		{
			name:    "NoFeeds",
			config:  newConfig(),
			wantErr: "at least one feed required",
		},
		{
			name: "BearerWithoutDigestPath",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root, AuthMode: httpauth.ModeBearer,
			}),
			wantErr: "token digests path required",
		},
		{
			name: "BearerMissingDigestFile",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root,
				AuthMode: httpauth.ModeBearer, TokenDigestsPath: filepath.Join(root, "nope.json"),
			}),
			wantErr: "read token digest file",
		},
		{
			name: "BearerEmptyDigestFile",
			config: newConfig(httpfeed.FeedConfig{
				Name: "db0", ReplicaPath: root,
				AuthMode: httpauth.ModeBearer, TokenDigestsPath: badDigestPath,
			}),
			wantErr: "no digests",
		},
		{
			name:    "EmptyAddr",
			config:  httpfeed.Config{Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)}},
			wantErr: "listen address required",
		},
		{
			name:    "WildcardPortOnly",
			config:  httpfeed.Config{Addr: ":8080", Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name:    "WildcardIPv4",
			config:  httpfeed.Config{Addr: "0.0.0.0:8080", Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name:    "WildcardIPv6",
			config:  httpfeed.Config{Addr: "[::]:8080", Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)}},
			wantErr: "wildcard listen address",
		},
		{
			name: "WildcardAllowedExplicitly",
			config: httpfeed.Config{
				Addr: "0.0.0.0:8080", AllowPublicBind: true,
				Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)},
			},
		},
		{
			name:    "MissingPort",
			config:  httpfeed.Config{Addr: "127.0.0.1", Feeds: []httpfeed.FeedConfig{noneFeed("db0", root)}},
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

func TestServer_FeedID(t *testing.T) {
	t.Run("PersistsAcrossRestarts", func(t *testing.T) {
		root := t.TempDir()

		s0, url0 := startServer(t, newConfig(noneFeed("db0", root)))
		id0 := metaFeedID(t, url0, "db0")
		if len(id0) != 32 || !isLowerHex(id0) {
			t.Fatalf("feed id %q is not 32 lowercase hex chars", id0)
		}

		buf, err := os.ReadFile(filepath.Join(root, "feed-id"))
		if err != nil {
			t.Fatalf("read feed-id file: %v", err)
		}
		if got := strings.TrimRight(string(buf), "\n"); got != id0 {
			t.Fatalf("feed-id file=%q, served=%q", got, id0)
		}

		if err := s0.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		_, url1 := startServer(t, newConfig(noneFeed("db0", root)))
		if id1 := metaFeedID(t, url1, "db0"); id1 != id0 {
			t.Fatalf("feed id changed across restart: %q -> %q", id0, id1)
		}
	})

	t.Run("TrailingNewlineTolerated", func(t *testing.T) {
		root := t.TempDir()
		const id = "0123456789abcdef0123456789abcdef"
		if err := os.WriteFile(filepath.Join(root, "feed-id"), []byte(id+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, url := startServer(t, newConfig(noneFeed("db0", root)))
		if got := metaFeedID(t, url, "db0"); got != id {
			t.Fatalf("feed id=%q, want %q", got, id)
		}
	})

	t.Run("MalformedFileFailsStart", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "feed-id"), []byte("NOT-HEX\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		s, err := httpfeed.NewServer(newConfig(noneFeed("db0", root)))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := s.Start(context.Background()); err == nil {
			t.Fatal("expected Start to fail on malformed feed identity")
		} else if !strings.Contains(err.Error(), "malformed feed identity") {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("close unstarted server: %v", err)
		}
	})
}

func TestServer_Meta(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 5, []byte("payload"))

	_, url := startServer(t, newConfig(noneFeed("db0", root)))

	resp, body := httpGet(t, url+"/v1/feeds/db0/meta")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, body)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("content-type=%q", got)
	}

	var m struct {
		FeedID string `json:"feed_id"`
		TXID   string `json:"txid"`
		Now    string `json:"now"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatalf("decode meta: %v", err)
	}
	if len(m.FeedID) != 32 || !isLowerHex(m.FeedID) {
		t.Fatalf("feed_id=%q", m.FeedID)
	}
	if got := resp.Header.Get("Litestream-Feed-Id"); got != m.FeedID {
		t.Fatalf("Litestream-Feed-Id=%q, body feed_id=%q", got, m.FeedID)
	}
	if m.TXID != "0000000000000005" {
		t.Fatalf("txid=%q, want 0000000000000005", m.TXID)
	}
	if _, err := time.Parse(time.RFC3339Nano, m.Now); err != nil {
		t.Fatalf("now=%q is not RFC3339: %v", m.Now, err)
	}

	t.Run("EmptyFeed", func(t *testing.T) {
		root := t.TempDir()
		_, url := startServer(t, newConfig(noneFeed("db1", root)))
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

func TestServer_Routing(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(noneFeed("db0", root)))
	feedID := metaFeedID(t, url, "db0")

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
		{"OutsidePrefix", "/v1/other/db0/meta"},
		{"DotDotFeed", "/v1/feeds/../feeds/db0/meta"},
		{"DotDotFile", "/v1/feeds/db0/ltx/0/../../../feed-id"},
		{"EncodedDotDotFile", "/v1/feeds/db0/ltx/0/%2e%2e/feed-id"},
		{"EncodedSlashFile", "/v1/feeds/db0/ltx/0/..%2ffeed-id"},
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
			if strings.Contains(string(body), feedID) {
				t.Fatalf("error body leaks feed id content: %s", body)
			}
			if strings.Contains(string(body), root) {
				t.Fatalf("error body leaks filesystem path: %s", body)
			}
		})
	}

	t.Run("KnownFeed404CarriesFeedID", func(t *testing.T) {
		resp, _ := httpGet(t, url+"/v1/feeds/db0/foo")
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status=%d", resp.StatusCode)
		}
		if got := resp.Header.Get("Litestream-Feed-Id"); got != feedID {
			t.Fatalf("Litestream-Feed-Id=%q, want %q", got, feedID)
		}
	})
}

func TestServer_MethodNotAllowed(t *testing.T) {
	root := t.TempDir()
	writeLTX(t, root, 0, 1, 2, []byte("data"))
	_, url := startServer(t, newConfig(noneFeed("db0", root)))

	paths := []string{
		"/v1/feeds/db0/meta",
		"/v1/feeds/db0/ltx?level=0",
		"/v1/feeds/db0/ltx/0/0000000000000001-0000000000000002.ltx",
		"/v1/feeds/db0/events",
	}
	for _, path := range paths {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
			t.Run(method+" "+path, func(t *testing.T) {
				resp, body := doRequest(t, method, url+path, nil)
				if resp.StatusCode != http.StatusMethodNotAllowed {
					t.Fatalf("status=%d body=%s, want 405", resp.StatusCode, body)
				}
				if resp.Header.Get("Allow") == "" {
					t.Fatal("missing Allow header")
				}
				if resp.Header.Get("Litestream-Feed-Id") == "" {
					t.Fatal("missing Litestream-Feed-Id header")
				}
			})
		}
	}

	t.Run("HeadEventsNotAllowed", func(t *testing.T) {
		resp, _ := doRequest(t, http.MethodHead, url+"/v1/feeds/db0/events", nil)
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("status=%d, want 405", resp.StatusCode)
		}
	})
}

func isLowerHex(s string) bool {
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// readSSELines pumps decoded SSE lines from a response body into a channel.
type sseStream struct {
	cancel context.CancelFunc
	resp   *http.Response
	lines  chan string
}

// openSSE connects to an SSE endpoint and starts a line reader.
func openSSE(tb testing.TB, url string, header map[string]string) *sseStream {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		cancel()
		tb.Fatalf("new sse request: %v", err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		tb.Fatalf("connect sse: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		cancel()
		tb.Fatalf("sse status=%d body=%s", resp.StatusCode, body)
	}

	st := &sseStream{cancel: cancel, resp: resp, lines: make(chan string, 64)}
	go func() {
		defer close(st.lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			st.lines <- sc.Text()
		}
	}()
	tb.Cleanup(st.close)
	return st
}

func (s *sseStream) close() {
	s.cancel()
	_ = s.resp.Body.Close()
}

// nextLine returns the next SSE line, or ok=false on timeout or stream end.
func (s *sseStream) nextLine(timeout time.Duration) (string, bool) {
	select {
	case line, ok := <-s.lines:
		return line, ok
	case <-time.After(timeout):
		return "", false
	}
}

// nextEvent reads until a complete non-comment event frame arrives.
func (s *sseStream) nextEvent(tb testing.TB, timeout time.Duration) (id, event, data string) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		line, ok := s.nextLine(time.Until(deadline))
		if !ok {
			tb.Fatalf("timed out waiting for sse event (partial id=%q event=%q data=%q)", id, event, data)
		}
		switch {
		case line == "":
			if id != "" || event != "" || data != "" {
				return id, event, data
			}
		case strings.HasPrefix(line, ":"):
			// comment (heartbeat); skip
		case strings.HasPrefix(line, "id: "):
			id = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "event: "):
			event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			data = strings.TrimPrefix(line, "data: ")
		}
	}
}

// expectNoEvent asserts that no event frame arrives within d; heartbeats
// are permitted.
func (s *sseStream) expectNoEvent(tb testing.TB, d time.Duration) {
	tb.Helper()
	deadline := time.Now().Add(d)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return
		}
		line, ok := s.nextLine(remaining)
		if !ok {
			return
		}
		if strings.HasPrefix(line, "event:") || strings.HasPrefix(line, "id:") {
			tb.Fatalf("unexpected sse event line %q", line)
		}
	}
}
