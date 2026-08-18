package httpreplica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/httpauth"
)

const (
	testFeedID  = "0123456789abcdef0123456789abcdef"
	otherFeedID = "fedcba9876543210fedcba9876543210"
	feedPath    = "/v1/feeds/db"
)

// stubServer is an httptest server that stamps the feed identity header on
// every response and counts requests.
type stubServer struct {
	*httptest.Server
	feedID   atomic.Value // string
	requests atomic.Int64
}

func newStubServer(t *testing.T, feedID string, handler http.HandlerFunc) *stubServer {
	t.Helper()

	s := &stubServer{}
	s.feedID.Store(feedID)
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		w.Header().Set(FeedIDHeader, s.feedID.Load().(string))
		handler(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *stubServer) feedURL() string { return s.URL + feedPath }

func newTestClient(t *testing.T, cfg Config) *ReplicaClient {
	t.Helper()

	c, err := NewReplicaClient(cfg)
	if err != nil {
		t.Fatalf("NewReplicaClient: %v", err)
	}

	// Deterministic, fast event-stream behavior for tests.
	c.backoffInitial = 10 * time.Millisecond
	c.backoffCap = 50 * time.Millisecond
	c.stableConnDuration = time.Hour
	return c
}

func noneConfig(url string) Config {
	return Config{URL: url, AuthMode: httpauth.ModeNone}
}

func writeMeta(w http.ResponseWriter, feedID string, txid ltx.TXID) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"feed_id":%q,"txid":%q,"now":%q}`, feedID, txid.String(), time.Now().UTC().Format(time.RFC3339))
}

func boolPtr(v bool) *bool { return &v }

func TestNewReplicaClient_Validation(t *testing.T) {
	for _, tt := range []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name:    "MissingURL",
			cfg:     Config{AuthMode: httpauth.ModeNone},
			wantErr: "URL required",
		},
		{
			name:    "BadScheme",
			cfg:     Config{URL: "ftp://host/v1/feeds/db", AuthMode: httpauth.ModeNone},
			wantErr: "scheme must be http or https",
		},
		{
			name:    "MissingHost",
			cfg:     Config{URL: "http:///v1/feeds/db", AuthMode: httpauth.ModeNone},
			wantErr: "host required",
		},
		{
			name:    "MissingPath",
			cfg:     Config{URL: "http://host", AuthMode: httpauth.ModeNone},
			wantErr: "feed path required",
		},
		{
			name:    "RootPath",
			cfg:     Config{URL: "http://host/", AuthMode: httpauth.ModeNone},
			wantErr: "feed path required",
		},
		{
			name:    "MissingAuthMode",
			cfg:     Config{URL: "http://host/v1/feeds/db"},
			wantErr: "auth mode required",
		},
		{
			name:    "InvalidAuthMode",
			cfg:     Config{URL: "http://host/v1/feeds/db", AuthMode: "basic"},
			wantErr: "invalid auth mode",
		},
		{
			name:    "BearerWithoutToken",
			cfg:     Config{URL: "http://host/v1/feeds/db", AuthMode: httpauth.ModeBearer},
			wantErr: "requires a bearer token",
		},
		{
			name:    "NoneWithToken",
			cfg:     Config{URL: "http://host/v1/feeds/db", AuthMode: httpauth.ModeNone, BearerToken: "tok"},
			wantErr: "forbids a bearer token",
		},
		{
			name: "ValidNone",
			cfg:  Config{URL: "http://host/v1/feeds/db", AuthMode: httpauth.ModeNone},
		},
		{
			name: "ValidBearer",
			cfg:  Config{URL: "https://host/v1/feeds/db", AuthMode: httpauth.ModeBearer, BearerToken: "tok"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewReplicaClient(tt.cfg)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got, want := c.Type(), ReplicaClientType; got != want {
					t.Fatalf("Type()=%q, want %q", got, want)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestReplicaClient_Init(t *testing.T) {
	var metaN atomic.Int64
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != feedPath+"/meta" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		metaN.Add(1)
		writeMeta(w, testFeedID, 42)
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if got, want := c.FeedID(), testFeedID; got != want {
		t.Fatalf("FeedID()=%q, want %q", got, want)
	}

	// Init is idempotent: no second request.
	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("second Init: %v", err)
	}
	if got := metaN.Load(); got != 1 {
		t.Fatalf("meta requests=%d, want 1", got)
	}
}

func TestReplicaClient_FeedChanged(t *testing.T) {
	emptyListing := func(w http.ResponseWriter) {
		fmt.Fprintf(w, `{"feed_id":%q,"level":0,"truncated":false,"files":[]}`, testFeedID)
	}

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case feedPath + "/meta":
			writeMeta(w, testFeedID, 42)
		case feedPath + "/ltx":
			emptyListing(w)
		default: // file endpoint
			_, _ = w.Write([]byte("ltxdata"))
		}
	})

	assertFeedChanged := func(t *testing.T, err error) {
		t.Helper()
		var fc *ErrFeedChanged
		if !errors.As(err, &fc) {
			t.Fatalf("expected *ErrFeedChanged, got %v", err)
		}
		if fc.Pinned != testFeedID || fc.Remote != otherFeedID {
			t.Fatalf("ErrFeedChanged=%+v, want pinned=%s remote=%s", fc, testFeedID, otherFeedID)
		}
		if !errors.Is(err, litestream.ErrReplicaInvalidated) {
			t.Fatalf("expected errors.Is(err, ErrReplicaInvalidated) for %v", err)
		}
	}

	t.Run("Listing", func(t *testing.T) {
		s.feedID.Store(testFeedID)
		c := newTestClient(t, noneConfig(s.feedURL()))

		// Lazy pin on first response even though Init was skipped.
		if _, err := c.LTXFiles(context.Background(), 0, 0, false); err != nil {
			t.Fatalf("LTXFiles: %v", err)
		}
		if got, want := c.FeedID(), testFeedID; got != want {
			t.Fatalf("lazy pin FeedID()=%q, want %q", got, want)
		}

		s.feedID.Store(otherFeedID)
		_, err := c.LTXFiles(context.Background(), 0, 0, false)
		assertFeedChanged(t, err)
	})

	t.Run("File", func(t *testing.T) {
		s.feedID.Store(testFeedID)
		c := newTestClient(t, noneConfig(s.feedURL()))
		if err := c.Init(context.Background()); err != nil {
			t.Fatalf("Init: %v", err)
		}

		s.feedID.Store(otherFeedID)
		_, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 0, 0)
		assertFeedChanged(t, err)
	})

	t.Run("Meta", func(t *testing.T) {
		s.feedID.Store(testFeedID)
		c := newTestClient(t, noneConfig(s.feedURL()))

		// Pin via the listing endpoint, then Init against a changed feed.
		if _, err := c.LTXFiles(context.Background(), 0, 0, false); err != nil {
			t.Fatalf("LTXFiles: %v", err)
		}
		s.feedID.Store(otherFeedID)
		assertFeedChanged(t, c.Init(context.Background()))
	})
}

func TestReplicaClient_LTXFiles(t *testing.T) {
	var mu sync.Mutex
	var gotLevel, gotSeek string

	createdAt := time.Date(2026, 8, 18, 10, 0, 0, 0, time.UTC)

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != feedPath+"/ltx" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		gotLevel = r.URL.Query().Get("level")
		_, hasSeek := r.URL.Query()["seek"]
		gotSeek = r.URL.Query().Get("seek")
		if !hasSeek {
			gotSeek = "<absent>"
		}
		mu.Unlock()

		fmt.Fprintf(w, `{
			"feed_id": %q,
			"level": 1,
			"truncated": false,
			"files": [
				{"level": 1, "min_txid": "0000000000000005", "max_txid": "0000000000000009",
				 "size": 2048, "created_at": %q},
				{"level": 1, "min_txid": "0000000000000001", "max_txid": "0000000000000004",
				 "size": 4096, "created_at": %q}
			]
		}`, testFeedID, createdAt.Format(time.RFC3339), createdAt.Add(-time.Minute).Format(time.RFC3339))
	})

	c := newTestClient(t, noneConfig(s.feedURL()))

	itr, err := c.LTXFiles(context.Background(), 1, 0, false)
	if err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}

	infos, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("SliceFileIterator: %v", err)
	}
	if len(infos) != 2 {
		t.Fatalf("len(infos)=%d, want 2", len(infos))
	}

	// Iterator is ordered by MinTXID ascending.
	if infos[0].MinTXID != 1 || infos[0].MaxTXID != 4 || infos[0].Size != 4096 {
		t.Fatalf("infos[0]=%+v", infos[0])
	}
	if !infos[0].CreatedAt.Equal(createdAt.Add(-time.Minute)) {
		t.Fatalf("infos[0].CreatedAt=%v", infos[0].CreatedAt)
	}
	if infos[1].MinTXID != 5 || infos[1].MaxTXID != 9 || infos[1].Size != 2048 {
		t.Fatalf("infos[1]=%+v", infos[1])
	}
	if infos[0].Level != 1 || infos[1].Level != 1 {
		t.Fatalf("levels=%d,%d, want 1,1", infos[0].Level, infos[1].Level)
	}

	mu.Lock()
	if gotLevel != "1" || gotSeek != "<absent>" {
		t.Fatalf("query level=%q seek=%q, want level=1 seek absent", gotLevel, gotSeek)
	}
	mu.Unlock()

	// Seek passes through as 16-hex.
	if _, err := c.LTXFiles(context.Background(), 1, 0x10, false); err != nil {
		t.Fatalf("LTXFiles(seek): %v", err)
	}
	mu.Lock()
	if gotSeek != "0000000000000010" {
		t.Fatalf("query seek=%q, want 0000000000000010", gotSeek)
	}
	mu.Unlock()
}

func TestReplicaClient_LTXFiles_TruncatedWarning(t *testing.T) {
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"feed_id":%q,"level":0,"truncated":true,"files":[
			{"level":0,"min_txid":"0000000000000001","max_txid":"0000000000000001","size":512,"created_at":"2026-08-18T00:00:00Z"}
		]}`, testFeedID)
	})

	c := newTestClient(t, noneConfig(s.feedURL()))

	var buf bytes.Buffer
	c.SetLogger(slog.New(slog.NewTextHandler(&buf, nil)))

	itr, err := c.LTXFiles(context.Background(), 0, 0, false)
	if err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}
	infos, err := ltx.SliceFileIterator(itr)
	if err != nil {
		t.Fatalf("SliceFileIterator: %v", err)
	} else if len(infos) != 1 {
		t.Fatalf("len(infos)=%d, want 1", len(infos))
	}

	if !strings.Contains(buf.String(), "truncated") {
		t.Fatalf("expected truncation warning in log output, got: %s", buf.String())
	}
}

func TestReplicaClient_OpenLTXFile(t *testing.T) {
	content := []byte("hello world ltx contents")

	var mu sync.Mutex
	var gotPath, gotRange string
	var rangeSent bool

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotRange = r.Header.Get("Range")
		rangeSent = gotRange != ""
		mu.Unlock()
		http.ServeContent(w, r, "x.ltx", time.Now(), bytes.NewReader(content))
	})

	c := newTestClient(t, noneConfig(s.feedURL()))

	t.Run("Full", func(t *testing.T) {
		rc, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 0, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile: %v", err)
		}
		defer rc.Close()

		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !bytes.Equal(b, content) {
			t.Fatalf("body=%q, want %q", b, content)
		}

		mu.Lock()
		defer mu.Unlock()
		if want := feedPath + "/ltx/0/0000000000000001-0000000000000002.ltx"; gotPath != want {
			t.Fatalf("path=%q, want %q", gotPath, want)
		}
		if rangeSent {
			t.Fatalf("unexpected Range header %q on full read", gotRange)
		}
	})

	t.Run("RangeOffsetAndSize", func(t *testing.T) {
		rc, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 6, 5)
		if err != nil {
			t.Fatalf("OpenLTXFile: %v", err)
		}
		defer rc.Close()

		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if want := content[6:11]; !bytes.Equal(b, want) {
			t.Fatalf("body=%q, want %q", b, want)
		}

		mu.Lock()
		defer mu.Unlock()
		if want := "bytes=6-10"; gotRange != want {
			t.Fatalf("Range=%q, want %q", gotRange, want)
		}
	})

	t.Run("RangeOffsetOnly", func(t *testing.T) {
		rc, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 6, 0)
		if err != nil {
			t.Fatalf("OpenLTXFile: %v", err)
		}
		defer rc.Close()

		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if want := content[6:]; !bytes.Equal(b, want) {
			t.Fatalf("body=%q, want %q", b, want)
		}

		mu.Lock()
		defer mu.Unlock()
		if want := "bytes=6-"; gotRange != want {
			t.Fatalf("Range=%q, want %q", gotRange, want)
		}
	})

	t.Run("SizeLimitsReader", func(t *testing.T) {
		// Server that answers 206 but returns more bytes than requested.
		over := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-99/%d", len(content)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(content)
		})
		oc := newTestClient(t, noneConfig(over.feedURL()))

		rc, err := oc.OpenLTXFile(context.Background(), 0, 1, 2, 0, 4)
		if err != nil {
			t.Fatalf("OpenLTXFile: %v", err)
		}
		defer rc.Close()

		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if want := content[:4]; !bytes.Equal(b, want) {
			t.Fatalf("body=%q, want %q", b, want)
		}
	})

	t.Run("RangeIgnoredIsError", func(t *testing.T) {
		full := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content) // 200 despite Range
		})
		fc := newTestClient(t, noneConfig(full.feedURL()))

		_, err := fc.OpenLTXFile(context.Background(), 0, 1, 2, 6, 5)
		if err == nil {
			t.Fatal("expected error for 200 response to range request")
		}
		if !strings.Contains(err.Error(), "206") {
			t.Fatalf("error %q does not mention 206", err)
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		nf := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error": "ltx file not found"}`))
		})
		nc := newTestClient(t, noneConfig(nf.feedURL()))

		_, err := nc.OpenLTXFile(context.Background(), 0, 1, 2, 0, 0)
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected errors.Is(err, os.ErrNotExist), got %v", err)
		}
	})
}

func TestReplicaClient_ReadOnly(t *testing.T) {
	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request: %s %s", r.Method, r.URL)
	})
	c := newTestClient(t, noneConfig(s.feedURL()))

	if _, err := c.WriteLTXFile(context.Background(), 0, 1, 2, strings.NewReader("x")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("WriteLTXFile err=%v, want ErrReadOnly", err)
	}
	if err := c.DeleteLTXFiles(context.Background(), []*ltx.FileInfo{{Level: 0, MinTXID: 1, MaxTXID: 2}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("DeleteLTXFiles err=%v, want ErrReadOnly", err)
	}
	if err := c.DeleteAll(context.Background()); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("DeleteAll err=%v, want ErrReadOnly", err)
	}

	if got := s.requests.Load(); got != 0 {
		t.Fatalf("server saw %d requests, want 0", got)
	}
}

func TestReplicaClient_BearerAuth(t *testing.T) {
	const token = "secret-token"

	var mu sync.Mutex
	auths := map[string]string{} // path -> Authorization header

	s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths[r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()

		switch r.URL.Path {
		case feedPath + "/meta":
			writeMeta(w, testFeedID, 1)
		case feedPath + "/ltx":
			fmt.Fprintf(w, `{"feed_id":%q,"level":0,"truncated":false,"files":[]}`, testFeedID)
		default:
			_, _ = w.Write([]byte("data"))
		}
	})

	c := newTestClient(t, Config{URL: s.feedURL(), AuthMode: httpauth.ModeBearer, BearerToken: token})

	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	if _, err := c.LTXFiles(context.Background(), 0, 0, false); err != nil {
		t.Fatalf("LTXFiles: %v", err)
	}
	rc, err := c.OpenLTXFile(context.Background(), 0, 1, 2, 0, 0)
	if err != nil {
		t.Fatalf("OpenLTXFile: %v", err)
	}
	_ = rc.Close()

	mu.Lock()
	defer mu.Unlock()
	for _, path := range []string{
		feedPath + "/meta",
		feedPath + "/ltx",
		feedPath + "/ltx/0/0000000000000001-0000000000000002.ltx",
	} {
		if got, want := auths[path], "Bearer "+token; got != want {
			t.Fatalf("Authorization for %s = %q, want %q", path, got, want)
		}
	}
}

func TestNewReplicaClientFromURL(t *testing.T) {
	t.Run("Bearer", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("https://:tok123@example.com/v1/feeds/db?auth=bearer")
		if err != nil {
			t.Fatalf("NewReplicaClientFromURL: %v", err)
		}
		c := client.(*ReplicaClient)
		if c.cfg.AuthMode != httpauth.ModeBearer || c.cfg.BearerToken != "tok123" {
			t.Fatalf("cfg=%+v, want bearer/tok123", c.cfg.AuthMode)
		}
		if got, want := c.URL(), "https://example.com/v1/feeds/db"; got != want {
			t.Fatalf("URL()=%q, want %q", got, want)
		}
	})

	t.Run("MissingAuth", func(t *testing.T) {
		if _, err := litestream.NewReplicaClientFromURL("http://example.com/v1/feeds/db"); err == nil {
			t.Fatal("expected error for missing auth mode")
		}
	})

	t.Run("EventsDisabled", func(t *testing.T) {
		client, err := litestream.NewReplicaClientFromURL("http://example.com/v1/feeds/db?auth=none&events=false")
		if err != nil {
			t.Fatalf("NewReplicaClientFromURL: %v", err)
		}
		c := client.(*ReplicaClient)
		if c.cfg.EventStream == nil || *c.cfg.EventStream {
			t.Fatalf("EventStream=%v, want false", c.cfg.EventStream)
		}
	})
}
