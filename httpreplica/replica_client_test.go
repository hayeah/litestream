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
)

const (
	testFeedID  = "test-feed-id-v1"
	otherFeedID = "other-feed-id-v2"
	feedPath    = "/v1/feeds/db"
)

// stubServer is an httptest server that stamps the feed identity header on
// every response and counts requests. Storing an empty feedID omits the
// header entirely.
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
		if id := s.feedID.Load().(string); id != "" {
			w.Header().Set(FeedIDHeader, id)
		}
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
	// Keep hung-endpoint tests fast.
	c.waitGrace = 100 * time.Millisecond
	return c
}

func noneConfig(url string) Config {
	return Config{URL: url, Auth: "none"}
}

func writeMeta(w http.ResponseWriter, txid ltx.TXID) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"txid":%q,"now":%q}`, txid.String(), time.Now().UTC().Format(time.RFC3339))
}

func boolPtr(v bool) *bool { return &v }

// assertIdentityError requires err to be a fatal *litestream.FeedIdentityError
// with the given expected/received identities.
func assertIdentityError(t *testing.T, err error, expected, received string) {
	t.Helper()
	var fe *litestream.FeedIdentityError
	if !errors.As(err, &fe) {
		t.Fatalf("expected *litestream.FeedIdentityError, got %v", err)
	}
	if fe.Expected != expected || fe.Received != received {
		t.Fatalf("FeedIdentityError=%+v, want expected=%q received=%q", fe, expected, received)
	}
	if !errors.Is(err, litestream.ErrFeedIdentity) {
		t.Fatalf("expected errors.Is(err, ErrFeedIdentity) for %v", err)
	}
}

func TestNewReplicaClient_Validation(t *testing.T) {
	for _, tt := range []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name:    "MissingURL",
			cfg:     Config{Auth: "none"},
			wantErr: "URL required",
		},
		{
			name:    "BadScheme",
			cfg:     Config{URL: "ftp://host/v1/feeds/db", Auth: "none"},
			wantErr: "scheme must be http or https",
		},
		{
			name:    "MissingHost",
			cfg:     Config{URL: "http:///v1/feeds/db", Auth: "none"},
			wantErr: "host required",
		},
		{
			name:    "MissingPath",
			cfg:     Config{URL: "http://host", Auth: "none"},
			wantErr: "feed path required",
		},
		{
			name:    "RootPath",
			cfg:     Config{URL: "http://host/", Auth: "none"},
			wantErr: "feed path required",
		},
		{
			name:    "MissingAuth",
			cfg:     Config{URL: "http://host/v1/feeds/db"},
			wantErr: "explicit auth acknowledgment",
		},
		{
			name:    "UnsupportedAuth",
			cfg:     Config{URL: "http://host/v1/feeds/db", Auth: "bearer"},
			wantErr: "explicit auth acknowledgment",
		},
		{
			name: "ValidNone",
			cfg:  Config{URL: "http://host/v1/feeds/db", Auth: "none"},
		},
		{
			name: "ValidHTTPS",
			cfg:  Config{URL: "https://host/v1/feeds/db", Auth: "none"},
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
		writeMeta(w, 42)
	})

	c := newTestClient(t, noneConfig(s.feedURL()))
	if err := c.Init(context.Background()); err != nil {
		t.Fatalf("Init: %v", err)
	}
	// An unconfigured client pins the first metadata identity in memory.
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

func TestReplicaClient_FeedIdentity(t *testing.T) {
	newServer := func(t *testing.T) *stubServer {
		return newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.URL.Path == feedPath+"/meta":
				writeMeta(w, 42)
			case r.URL.Path == feedPath+"/ltx":
				fmt.Fprint(w, `{"level":0,"truncated":false,"files":[]}`)
			case strings.HasPrefix(r.URL.Path, feedPath+"/position"):
				fmt.Fprint(w, "43\n")
			default: // file endpoint
				_, _ = w.Write([]byte("ltxdata"))
			}
		})
	}

	t.Run("ExplicitMatch", func(t *testing.T) {
		s := newServer(t)
		c := newTestClient(t, Config{URL: s.feedURL(), Auth: "none", FeedID: testFeedID})
		if err := c.Init(context.Background()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		if _, err := c.LTXFiles(context.Background(), 0, 0, false); err != nil {
			t.Fatalf("LTXFiles: %v", err)
		}
	})

	t.Run("ExplicitMismatchIsFatalEverywhere", func(t *testing.T) {
		s := newServer(t)
		c := newTestClient(t, Config{URL: s.feedURL(), Auth: "none", FeedID: otherFeedID})

		assertIdentityError(t, c.Init(context.Background()), otherFeedID, testFeedID)

		_, err := c.LTXFiles(context.Background(), 0, 0, false)
		assertIdentityError(t, err, otherFeedID, testFeedID)

		_, err = c.OpenLTXFile(context.Background(), 0, 1, 2, 0, 0)
		assertIdentityError(t, err, otherFeedID, testFeedID)

		_, err = c.OpenLTXFile(context.Background(), 0, 1, 2, 0, 4) // range request
		assertIdentityError(t, err, otherFeedID, testFeedID)

		_, err = c.WaitPosition(context.Background(), 0, time.Second)
		assertIdentityError(t, err, otherFeedID, testFeedID)
	})

	t.Run("LazyPinThenMismatch", func(t *testing.T) {
		s := newServer(t)
		c := newTestClient(t, noneConfig(s.feedURL()))

		// Lazy pin on first response even though Init was skipped.
		if _, err := c.LTXFiles(context.Background(), 0, 0, false); err != nil {
			t.Fatalf("LTXFiles: %v", err)
		}
		if got, want := c.FeedID(), testFeedID; got != want {
			t.Fatalf("lazy pin FeedID()=%q, want %q", got, want)
		}

		// Never learn a replacement identity after the first value.
		s.feedID.Store(otherFeedID)
		_, err := c.LTXFiles(context.Background(), 0, 0, false)
		assertIdentityError(t, err, testFeedID, otherFeedID)
		if got := c.FeedID(); got != testFeedID {
			t.Fatalf("FeedID()=%q after mismatch, want pinned %q", got, testFeedID)
		}
	})

	t.Run("MismatchOnErrorResponseIsFatal", func(t *testing.T) {
		// A header that is present but different is always fatal,
		// regardless of response status.
		s := newStubServer(t, otherFeedID, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})
		c := newTestClient(t, Config{URL: s.feedURL(), Auth: "none", FeedID: testFeedID})
		_, err := c.LTXFiles(context.Background(), 0, 0, false)
		assertIdentityError(t, err, testFeedID, otherFeedID)
	})

	t.Run("Missing2xxIsFatal", func(t *testing.T) {
		s := newStubServer(t, "", func(w http.ResponseWriter, r *http.Request) {
			writeMeta(w, 42)
		})
		c := newTestClient(t, Config{URL: s.feedURL(), Auth: "none", FeedID: testFeedID})
		assertIdentityError(t, c.Init(context.Background()), testFeedID, "")
	})

	t.Run("MissingUnpinned2xxIsFatal", func(t *testing.T) {
		// Even with nothing expected yet, a 2xx without the header fails:
		// meta must return a non-empty identity.
		s := newStubServer(t, "", func(w http.ResponseWriter, r *http.Request) {
			writeMeta(w, 42)
		})
		c := newTestClient(t, noneConfig(s.feedURL()))
		assertIdentityError(t, c.Init(context.Background()), "", "")
	})

	t.Run("MissingNon2xxIsRetryable", func(t *testing.T) {
		// Intermediary-generated errors carry no header and must follow the
		// ordinary HTTP error path, never the fatal identity path.
		s := newStubServer(t, "", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "bad gateway", http.StatusBadGateway)
		})
		c := newTestClient(t, Config{URL: s.feedURL(), Auth: "none", FeedID: testFeedID})
		_, err := c.LTXFiles(context.Background(), 0, 0, false)
		if err == nil {
			t.Fatal("expected error")
		}
		if errors.Is(err, litestream.ErrFeedIdentity) {
			t.Fatalf("non-2xx without header must not be an identity error: %v", err)
		}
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
			"level": 1,
			"truncated": false,
			"files": [
				{"level": 1, "min_txid": "0000000000000005", "max_txid": "0000000000000009",
				 "size": 2048, "created_at": %q},
				{"level": 1, "min_txid": "0000000000000001", "max_txid": "0000000000000004",
				 "size": 4096, "created_at": %q}
			]
		}`, createdAt.Format(time.RFC3339), createdAt.Add(-time.Minute).Format(time.RFC3339))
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
		fmt.Fprint(w, `{"level":0,"truncated":true,"files":[
			{"level":0,"min_txid":"0000000000000001","max_txid":"0000000000000001","size":512,"created_at":"2026-08-18T00:00:00Z"}
		]}`)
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

func TestReplicaClient_WaitPosition(t *testing.T) {
	t.Run("SendsParamsAndParses", func(t *testing.T) {
		var mu sync.Mutex
		var gotAfter, gotTimeout string

		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != feedPath+"/position" {
				t.Errorf("unexpected path: %s", r.URL.Path)
				http.NotFound(w, r)
				return
			}
			mu.Lock()
			gotAfter = r.URL.Query().Get("after")
			gotTimeout = r.URL.Query().Get("timeout")
			mu.Unlock()
			fmt.Fprint(w, "1a\n")
		})
		c := newTestClient(t, noneConfig(s.feedURL()))

		txid, err := c.WaitPosition(context.Background(), 0x19, time.Second)
		if err != nil {
			t.Fatalf("WaitPosition: %v", err)
		}
		if txid != 0x1a {
			t.Fatalf("txid=%x, want 1a", uint64(txid))
		}

		mu.Lock()
		defer mu.Unlock()
		if gotAfter != "19" {
			t.Fatalf("after=%q, want unpadded hex 19", gotAfter)
		}
		if gotTimeout != "1s" {
			t.Fatalf("timeout=%q, want 1s", gotTimeout)
		}
	})

	t.Run("ParseBodies", func(t *testing.T) {
		for _, tt := range []struct {
			body    string
			want    ltx.TXID
			wantErr bool
		}{
			{body: "0\n", want: 0}, // minimum
			{body: "1", want: 1},   // no trailing newline
			{body: "ffffffffffffffff\n", want: ltx.TXID(1<<64 - 1)}, // maximum
			{body: "0000000000000067\n", want: 0x67},                // padded accepted
			{body: "1ffffffffffffffff\n", wantErr: true},            // overflow
			{body: "\n", wantErr: true},                             // empty
			{body: "xyz\n", wantErr: true},                          // malformed
			{body: "12 34\n", wantErr: true},                        // not one token
			{body: "12\n34\n", wantErr: true},                       // not one line
		} {
			txid, err := parsePositionBody([]byte(tt.body))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("body=%q: expected error, got %x", tt.body, uint64(txid))
				}
				continue
			}
			if err != nil {
				t.Fatalf("body=%q: %v", tt.body, err)
			}
			if txid != tt.want {
				t.Fatalf("body=%q: txid=%x, want %x", tt.body, uint64(txid), uint64(tt.want))
			}
		}
	})

	t.Run("MalformedBodyIsError", func(t *testing.T) {
		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, "not-hex\n")
		})
		c := newTestClient(t, noneConfig(s.feedURL()))
		_, err := c.WaitPosition(context.Background(), 0, time.Second)
		if err == nil {
			t.Fatal("expected error")
		}
		if errors.Is(err, litestream.ErrFeedIdentity) {
			t.Fatalf("malformed body must be a transport error, not identity: %v", err)
		}
	})

	t.Run("NoContentIsNilAdvance", func(t *testing.T) {
		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		c := newTestClient(t, noneConfig(s.feedURL()))
		txid, err := c.WaitPosition(context.Background(), 5, time.Second)
		if err != nil || txid != 0 {
			t.Fatalf("txid=%x err=%v, want 0 nil", uint64(txid), err)
		}
	})

	t.Run("HungEndpointBoundedByDeadline", func(t *testing.T) {
		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done() // never answer
		})
		c := newTestClient(t, noneConfig(s.feedURL())) // waitGrace=100ms

		const wait = 100 * time.Millisecond
		start := time.Now()
		_, err := c.WaitPosition(context.Background(), 0, wait)
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected deadline error from hung endpoint")
		}
		if errors.Is(err, litestream.ErrFeedIdentity) {
			t.Fatalf("deadline must be a transport error, not identity: %v", err)
		}
		// Bounded by wait + grace (plus scheduling slack), never a stall.
		if elapsed > wait+c.waitGrace+2*time.Second {
			t.Fatalf("WaitPosition took %v, want ~%v", elapsed, wait+c.waitGrace)
		}
	})

	t.Run("CapacityDegradesToIntervalWait", func(t *testing.T) {
		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error": "position waiter limit reached"}`))
		})
		c := newTestClient(t, noneConfig(s.feedURL()))

		const wait = 50 * time.Millisecond
		start := time.Now()
		txid, err := c.WaitPosition(context.Background(), 0, wait)
		if err != nil || txid != 0 {
			t.Fatalf("txid=%x err=%v, want 0 nil", uint64(txid), err)
		}
		if elapsed := time.Since(start); elapsed < wait {
			t.Fatalf("WaitPosition returned after %v, want at least the %v interval", elapsed, wait)
		}
	})

	t.Run("NotifyDisabledMakesNoRequest", func(t *testing.T) {
		s := newStubServer(t, testFeedID, func(w http.ResponseWriter, r *http.Request) {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		})
		cfg := noneConfig(s.feedURL())
		cfg.Notify = boolPtr(false)
		c := newTestClient(t, cfg)

		const wait = 50 * time.Millisecond
		start := time.Now()
		txid, err := c.WaitPosition(context.Background(), 0, wait)
		if err != nil || txid != 0 {
			t.Fatalf("txid=%x err=%v, want 0 nil", uint64(txid), err)
		}
		if elapsed := time.Since(start); elapsed < wait {
			t.Fatalf("WaitPosition returned after %v, want at least the %v interval", elapsed, wait)
		}
		if got := s.requests.Load(); got != 0 {
			t.Fatalf("server saw %d requests, want 0", got)
		}
	})
}

func TestReplicaClient_FollowInterval(t *testing.T) {
	c := newTestClient(t, noneConfig("http://host/v1/feeds/db"))
	if got := c.FollowInterval(); got != DefaultPollInterval {
		t.Fatalf("FollowInterval()=%v, want %v", got, DefaultPollInterval)
	}

	cfg := noneConfig("http://host/v1/feeds/db")
	cfg.PollInterval = 5 * time.Second
	c = newTestClient(t, cfg)
	if got := c.FollowInterval(); got != 5*time.Second {
		t.Fatalf("FollowInterval()=%v, want 5s", got)
	}
}
