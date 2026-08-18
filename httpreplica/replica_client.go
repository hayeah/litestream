// Package httpreplica implements a read-only litestream.ReplicaClient that
// reads LTX files from an HTTP feed server speaking the protocol described in
// docs/http-replica.md. It also implements litestream.PositionWaiter via the
// feed's position long-poll endpoint.
//
// The client holds one expected feed identity: the configured FeedID, or —
// when none is configured — the first Litestream-Feed-Id response header it
// sees, pinned in memory for the process lifetime. Every response is
// validated against that expectation before its status or body is
// interpreted. A mismatched header, or a missing header on a 2xx response,
// is a fatal *litestream.FeedIdentityError; the follower stops rather than
// mixing histories.
package httpreplica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/internal"
)

// ReplicaClientType is the client type for this package.
const ReplicaClientType = "http"

// FeedIDHeader is the response header carrying the feed identity.
const FeedIDHeader = "Litestream-Feed-Id"

// DefaultPollInterval is the follow reconcile interval — and therefore the
// position long-poll wait — when none is configured.
const DefaultPollInterval = 30 * time.Second

// DefaultWaitGrace is added to the long-poll wait as the request deadline so
// a hung server cannot stall the follow loop past one interval.
const DefaultWaitGrace = 5 * time.Second

// Default timeouts for the HTTP client used when Config.HTTPClient is nil.
// There is deliberately no overall request or response-header timeout:
// position long-polls hold response headers for up to the wait duration, and
// large file downloads are governed by their contexts instead.
const (
	DefaultDialTimeout         = 10 * time.Second
	DefaultTLSHandshakeTimeout = 10 * time.Second
)

// ErrReadOnly is returned by all mutating methods; the HTTP replica is a
// read-only transport.
var ErrReadOnly = errors.New("http replica is read-only")

// Config configures a ReplicaClient.
type Config struct {
	// URL is the base URL of one feed, e.g. "https://host:2080/v1/feeds/db".
	URL string

	// FeedID is the expected feed identity. Optional: when empty, the first
	// identity header received is pinned in memory for the process
	// lifetime, which detects misrouting only within that lifetime.
	// Deployments that must reject a replaced history across restarts
	// configure the same explicit value on server and client.
	FeedID string

	// Auth is the required, explicit acknowledgment that the transport is
	// the entire security boundary. The only supported value is "none".
	Auth string

	// Notify enables position long-polling in follow mode. nil means true.
	// When disabled, the follower degrades to plain interval waits.
	Notify *bool

	// PollInterval is the follow reconcile interval (and long-poll wait).
	// Zero means DefaultPollInterval.
	PollInterval time.Duration

	// HTTPClient overrides the default HTTP client when non-nil.
	HTTPClient *http.Client
}

var _ litestream.ReplicaClient = (*ReplicaClient)(nil)
var _ litestream.PositionWaiter = (*ReplicaClient)(nil)

// ReplicaClient is a read-only client for an HTTP LTX feed.
type ReplicaClient struct {
	cfg        Config
	baseURL    string // normalized feed base URL, no trailing slash
	notify     bool
	waitGrace  time.Duration
	httpClient *http.Client
	logger     *slog.Logger

	mu          sync.Mutex
	initialized bool
	feedID      string // expected feed identity; empty until pinned
}

// NewReplicaClient returns a new instance of ReplicaClient.
// The configuration is validated eagerly: URL must be http/https with a
// non-empty host and path, and auth must be acknowledged explicitly.
func NewReplicaClient(cfg Config) (*ReplicaClient, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("http replica URL required")
	}
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse http replica URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("http replica URL scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("http replica URL host required")
	}
	if strings.Trim(u.Path, "/") == "" {
		return nil, fmt.Errorf("http replica URL feed path required")
	}
	if cfg.Auth != "none" {
		return nil, fmt.Errorf("http replica requires explicit auth acknowledgment; the only supported auth type is \"none\"")
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = defaultHTTPClient()
	}

	base := *u
	base.Path = strings.TrimRight(u.Path, "/")
	base.RawQuery = ""
	base.Fragment = ""
	base.User = nil

	return &ReplicaClient{
		cfg:        cfg,
		baseURL:    base.String(),
		notify:     cfg.Notify == nil || *cfg.Notify,
		waitGrace:  DefaultWaitGrace,
		httpClient: httpClient,
		logger:     slog.Default().WithGroup(ReplicaClientType),
		feedID:     cfg.FeedID,
	}, nil
}

// defaultHTTPClient returns the HTTP client used when none is configured:
// explicit dial and TLS-handshake timeouts, but no response-header or
// overall request timeout — position long-polls hold headers for up to the
// wait duration, and every request carries a context.
func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   DefaultDialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout: DefaultTLSHandshakeTimeout,
			IdleConnTimeout:     90 * time.Second,
			ForceAttemptHTTP2:   true,
		},
	}
}

// Type returns "http" as the client type.
func (c *ReplicaClient) Type() string {
	return ReplicaClientType
}

// SetLogger sets the logger for the client.
func (c *ReplicaClient) SetLogger(logger *slog.Logger) {
	c.logger = logger.WithGroup(ReplicaClientType)
}

// URL returns the configured feed base URL.
func (c *ReplicaClient) URL() string {
	return c.baseURL
}

// FeedID returns the expected feed identity, or an empty string if none has
// been configured or pinned yet.
func (c *ReplicaClient) FeedID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.feedID
}

// FollowInterval returns the reconcile interval a restore-follow loop should
// use for this replica: the configured PollInterval, or DefaultPollInterval.
func (c *ReplicaClient) FollowInterval() time.Duration {
	if c.cfg.PollInterval > 0 {
		return c.cfg.PollInterval
	}
	return DefaultPollInterval
}

// Init fetches feed metadata, verifying the expected feed identity or —
// when none is configured — pinning the server's identity in memory.
// It is idempotent: subsequent calls are no-ops.
func (c *ReplicaClient) Init(ctx context.Context) error {
	c.mu.Lock()
	if c.initialized {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	resp, err := c.get(ctx, c.baseURL+"/meta")
	if err != nil {
		return fmt.Errorf("fetch feed meta: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.verifyFeedID(resp); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return responseError("fetch feed meta", resp)
	}

	c.mu.Lock()
	c.initialized = true
	c.mu.Unlock()

	c.logger.Debug("initialized http replica", "url", c.baseURL, "feed_id", c.FeedID())
	return nil
}

// LTXFiles returns an iterator of LTX files on the feed for a given level,
// skipping files with MinTXID < seek. The useMetadata parameter is ignored:
// the server derives created_at from replica file ModTime, which preserves
// the LTX header timestamp, so it satisfies both modes.
func (c *ReplicaClient) LTXFiles(ctx context.Context, level int, seek ltx.TXID, useMetadata bool) (ltx.FileIterator, error) {
	q := url.Values{}
	q.Set("level", strconv.Itoa(level))
	if seek != 0 {
		q.Set("seek", seek.String())
	}

	resp, err := c.get(ctx, c.baseURL+"/ltx?"+q.Encode())
	if err != nil {
		return nil, fmt.Errorf("list ltx files: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.verifyFeedID(resp); err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseError("list ltx files", resp)
	}

	var listing struct {
		Level     int  `json:"level"`
		Truncated bool `json:"truncated"`
		Files     []struct {
			Level     int       `json:"level"`
			MinTXID   ltx.TXID  `json:"min_txid"`
			MaxTXID   ltx.TXID  `json:"max_txid"`
			Size      int64     `json:"size"`
			CreatedAt time.Time `json:"created_at"`
		} `json:"files"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		return nil, fmt.Errorf("decode ltx listing: %w", err)
	}

	if listing.Truncated {
		c.logger.Warn("ltx listing truncated by server; follower will re-reconcile", "level", level, "n", len(listing.Files))
	}

	infos := make([]*ltx.FileInfo, 0, len(listing.Files))
	for _, f := range listing.Files {
		infos = append(infos, &ltx.FileInfo{
			Level:     f.Level,
			MinTXID:   f.MinTXID,
			MaxTXID:   f.MaxTXID,
			Size:      f.Size,
			CreatedAt: f.CreatedAt.UTC(),
		})
	}
	return ltx.NewFileInfoSliceIterator(infos), nil
}

// OpenLTXFile returns a reader for an LTX file at the given position.
// When offset or size is non-zero a Range request is issued and the server
// must answer 206 Partial Content; a 200 full-body response to a range
// request is an error. Returns an error wrapping os.ErrNotExist when the
// file does not exist.
func (c *ReplicaClient) OpenLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, offset, size int64) (io.ReadCloser, error) {
	fileURL := fmt.Sprintf("%s/ltx/%d/%s", c.baseURL, level, ltx.FormatFilename(minTXID, maxTXID))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return nil, err
	}
	ranged := offset != 0 || size != 0
	if ranged {
		if size > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch ltx file: %w", err)
	}

	if err := c.verifyFeedID(resp); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}

	switch {
	case resp.StatusCode == http.StatusNotFound:
		_ = resp.Body.Close()
		return nil, litestream.NewLTXError("open", fileURL, level, uint64(minTXID), uint64(maxTXID), os.ErrNotExist)
	case ranged && resp.StatusCode == http.StatusOK:
		_ = resp.Body.Close()
		return nil, fmt.Errorf("fetch ltx file: server ignored range request (200, want 206)")
	case ranged && resp.StatusCode != http.StatusPartialContent,
		!ranged && resp.StatusCode != http.StatusOK:
		defer func() { _ = resp.Body.Close() }()
		return nil, responseError("fetch ltx file", resp)
	}

	if size > 0 {
		return internal.LimitReadCloser(resp.Body, size), nil
	}
	return resp.Body, nil
}

// WaitPosition blocks until the remote position exceeds after, wait elapses,
// or ctx is cancelled, using a single blocking GET to the feed's position
// endpoint. The returned TXID is advisory: the caller reconciles after every
// return regardless. A request deadline of wait plus a small grace bounds a
// hung server to one interval. When position notifications are disabled, or
// the server's waiter capacity is exhausted (503), the call degrades to a
// plain interval wait.
func (c *ReplicaClient) WaitPosition(ctx context.Context, after ltx.TXID, wait time.Duration) (ltx.TXID, error) {
	if !c.notify {
		return 0, sleepCtx(ctx, wait)
	}

	ctx, cancel := context.WithTimeout(ctx, wait+c.waitGrace)
	defer cancel()

	q := url.Values{}
	q.Set("after", strconv.FormatUint(uint64(after), 16))
	q.Set("timeout", wait.String())

	resp, err := c.get(ctx, c.baseURL+"/position?"+q.Encode())
	if err != nil {
		return 0, fmt.Errorf("wait position: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if err := c.verifyFeedID(resp); err != nil {
		return 0, err
	}

	switch resp.StatusCode {
	case http.StatusOK:
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64))
		if err != nil {
			return 0, fmt.Errorf("wait position: read body: %w", err)
		}
		txid, err := parsePositionBody(body)
		if err != nil {
			return 0, fmt.Errorf("wait position: %w", err)
		}
		return txid, nil
	case http.StatusNoContent:
		return 0, nil // timeout tick; the caller reconciles anyway
	case http.StatusServiceUnavailable:
		c.logger.Debug("position waiter capacity reached; degrading to interval wait")
		return 0, sleepCtx(ctx, wait)
	default:
		return 0, responseError("wait position", resp)
	}
}

// parsePositionBody parses a position long-poll 200 body: exactly one line
// holding an unpadded hexadecimal TXID.
func parsePositionBody(body []byte) (ltx.TXID, error) {
	s := strings.TrimSpace(string(body))
	if s == "" || strings.ContainsAny(s, " \t\r\n") {
		return 0, fmt.Errorf("malformed position body %q", body)
	}
	n, err := strconv.ParseUint(s, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("malformed position body %q: %w", body, err)
	}
	return ltx.TXID(n), nil
}

// sleepCtx sleeps for d or until ctx is done, returning ctx's error in the
// latter case.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// WriteLTXFile always returns ErrReadOnly without issuing a request.
func (c *ReplicaClient) WriteLTXFile(ctx context.Context, level int, minTXID, maxTXID ltx.TXID, r io.Reader) (*ltx.FileInfo, error) {
	return nil, ErrReadOnly
}

// DeleteLTXFiles always returns ErrReadOnly without issuing a request.
func (c *ReplicaClient) DeleteLTXFiles(ctx context.Context, a []*ltx.FileInfo) error {
	return ErrReadOnly
}

// DeleteAll always returns ErrReadOnly without issuing a request.
func (c *ReplicaClient) DeleteAll(ctx context.Context) error {
	return ErrReadOnly
}

// get issues a GET request.
func (c *ReplicaClient) get(ctx context.Context, rawURL string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	return c.httpClient.Do(req)
}

// verifyFeedID validates the response's feed identity header against the
// expected identity BEFORE the response status or body is interpreted,
// pinning the first identity seen when none is expected yet. A header that
// is present but different is always fatal. A missing header is fatal only
// on 2xx responses: a non-2xx response without the header follows the
// ordinary HTTP error path, so intermediary-generated errors cannot
// hard-kill a follower.
func (c *ReplicaClient) verifyFeedID(resp *http.Response) error {
	received := resp.Header.Get(FeedIDHeader)
	is2xx := resp.StatusCode >= 200 && resp.StatusCode < 300

	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case received == "" && is2xx:
		return &litestream.FeedIdentityError{Expected: c.feedID}
	case received == "":
		return nil
	case c.feedID == "":
		// Pin the first identity for this process lifetime. Never learn a
		// replacement after this.
		c.feedID = received
		return nil
	case received != c.feedID:
		return &litestream.FeedIdentityError{Expected: c.feedID, Received: received}
	}
	return nil
}

// responseError converts a non-2xx response into an error using the
// documented {"error": "<message>"} body when present. It never includes
// credentials.
func responseError(op string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))

	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &e); err == nil && e.Error != "" {
		return fmt.Errorf("%s: %s (status=%d)", op, e.Error, resp.StatusCode)
	}
	return fmt.Errorf("%s: unexpected status %d", op, resp.StatusCode)
}
