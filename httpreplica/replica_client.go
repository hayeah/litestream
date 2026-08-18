// Package httpreplica implements a read-only litestream.ReplicaClient that
// reads LTX files from an HTTP feed server speaking the protocol described in
// docs/http-replica.md. It also implements litestream.PositionNotifier via an
// advisory Server-Sent-Events stream (see events.go).
//
// The client pins the remote feed identity (the Litestream-Feed-Id response
// header) at Init and verifies it on every read-path response. On mismatch it
// returns *ErrFeedChanged, which wraps litestream.ErrReplicaInvalidated so
// followers stop applying and rebootstrap.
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
	"github.com/benbjohnson/litestream/httpauth"
	"github.com/benbjohnson/litestream/internal"
)

func init() {
	litestream.RegisterReplicaClientFactory("http", NewReplicaClientFromURL)
	litestream.RegisterReplicaClientFactory("https", NewReplicaClientFromURL)
}

// ReplicaClientType is the client type for this package.
const ReplicaClientType = "http"

// FeedIDHeader is the response header carrying the feed identity.
const FeedIDHeader = "Litestream-Feed-Id"

// Default timeouts for the HTTP client used when Config.HTTPClient is nil.
// There is deliberately no overall request timeout: SSE streams and large
// file downloads are governed by their contexts instead.
const (
	DefaultDialTimeout           = 10 * time.Second
	DefaultTLSHandshakeTimeout   = 10 * time.Second
	DefaultResponseHeaderTimeout = 30 * time.Second
)

// Event stream backoff defaults (see events.go).
const (
	DefaultBackoffInitial = 500 * time.Millisecond
	DefaultBackoffCap     = 30 * time.Second

	// defaultStableConnDuration is how long a stream must stay connected
	// before the reconnect backoff resets to its initial value.
	defaultStableConnDuration = 30 * time.Second
)

// ErrReadOnly is returned by all mutating methods; the HTTP replica is a
// read-only transport.
var ErrReadOnly = errors.New("http replica is read-only")

// ErrFeedChanged indicates the remote feed identity no longer matches the
// identity pinned at Init. It wraps litestream.ErrReplicaInvalidated so the
// follower stops applying and rebootstraps.
type ErrFeedChanged struct {
	Pinned string // feed id pinned by this client
	Remote string // feed id reported by the server
}

// Error implements the error interface.
func (e *ErrFeedChanged) Error() string {
	return fmt.Sprintf("remote feed changed: pinned feed id %s, remote feed id %s", e.Pinned, e.Remote)
}

// Unwrap allows errors.Is(err, litestream.ErrReplicaInvalidated).
func (e *ErrFeedChanged) Unwrap() error { return litestream.ErrReplicaInvalidated }

// Config configures a ReplicaClient.
type Config struct {
	// URL is the base URL of one feed, e.g. "https://host:2080/v1/feeds/db".
	URL string

	// AuthMode must be set explicitly; there is no default.
	AuthMode httpauth.Mode

	// BearerToken is required when AuthMode is "bearer" and forbidden when
	// AuthMode is "none". It is sent as "Authorization: Bearer <token>" on
	// every request and never logged.
	BearerToken string

	// EventStream enables the SSE position notifier. nil means true.
	EventStream *bool

	// PollInterval is the retry interval used when the server does not
	// provide the events endpoint (404). Zero means DefaultBackoffCap.
	PollInterval time.Duration

	// HTTPClient overrides the default HTTP client when non-nil.
	HTTPClient *http.Client
}

var _ litestream.ReplicaClient = (*ReplicaClient)(nil)
var _ litestream.PositionNotifier = (*ReplicaClient)(nil)

// ReplicaClient is a read-only client for an HTTP LTX feed.
type ReplicaClient struct {
	cfg        Config
	baseURL    string // normalized feed base URL, no trailing slash
	httpClient *http.Client
	logger     *slog.Logger

	mu          sync.Mutex
	initialized bool
	feedID      string // pinned feed identity; empty until pinned

	// Event stream tuning; overridden in tests.
	backoffInitial     time.Duration
	backoffCap         time.Duration
	stableConnDuration time.Duration
}

// NewReplicaClient returns a new instance of ReplicaClient.
// The configuration is validated eagerly: URL must be http/https with a
// non-empty host and path, and an auth mode must be chosen explicitly.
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

	if err := httpauth.ValidateMode(cfg.AuthMode); err != nil {
		return nil, err
	}
	switch cfg.AuthMode {
	case httpauth.ModeBearer:
		if cfg.BearerToken == "" {
			return nil, fmt.Errorf("auth mode %q requires a bearer token", cfg.AuthMode)
		}
	case httpauth.ModeNone:
		if cfg.BearerToken != "" {
			return nil, fmt.Errorf("auth mode %q forbids a bearer token", cfg.AuthMode)
		}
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
		httpClient: httpClient,
		logger:     slog.Default().WithGroup(ReplicaClientType),

		backoffInitial:     DefaultBackoffInitial,
		backoffCap:         DefaultBackoffCap,
		stableConnDuration: defaultStableConnDuration,
	}, nil
}

// NewReplicaClientFromURL creates a new ReplicaClient from URL components.
// This is used by the replica client factory registration. The auth mode is
// chosen with the required "auth" query parameter ("none" or "bearer"); in
// bearer mode the token comes from the URL userinfo (password if present,
// otherwise username). The optional "events" query parameter ("true"/"false")
// controls the SSE notifier.
func NewReplicaClientFromURL(scheme, host, urlPath string, query url.Values, userinfo *url.Userinfo) (litestream.ReplicaClient, error) {
	cfg := Config{
		URL:      (&url.URL{Scheme: scheme, Host: host, Path: urlPath}).String(),
		AuthMode: httpauth.Mode(query.Get("auth")),
	}
	if userinfo != nil {
		if pw, ok := userinfo.Password(); ok {
			cfg.BearerToken = pw
		} else {
			cfg.BearerToken = userinfo.Username()
		}
	}
	if s := query.Get("events"); s != "" {
		v, err := strconv.ParseBool(s)
		if err != nil {
			return nil, fmt.Errorf("invalid events parameter %q", s)
		}
		cfg.EventStream = &v
	}
	return NewReplicaClient(cfg)
}

// defaultHTTPClient returns the HTTP client used when none is configured:
// explicit dial/TLS-handshake/response-header timeouts, but no overall
// request timeout so SSE streams and large file GETs are governed only by
// their contexts.
func defaultHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   DefaultDialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   DefaultTLSHandshakeTimeout,
			ResponseHeaderTimeout: DefaultResponseHeaderTimeout,
			IdleConnTimeout:       90 * time.Second,
			ForceAttemptHTTP2:     true,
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

// FeedID returns the pinned feed identity, or an empty string if none has
// been pinned yet.
func (c *ReplicaClient) FeedID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.feedID
}

// Init fetches feed metadata and pins the remote feed identity.
// It is idempotent: subsequent calls are no-ops.
func (c *ReplicaClient) Init(ctx context.Context) error {
	c.mu.Lock()
	if c.initialized {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	resp, err := c.get(ctx, c.baseURL+"/meta", nil)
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

	var meta struct {
		FeedID string   `json:"feed_id"`
		TXID   ltx.TXID `json:"txid"`
		Now    string   `json:"now"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&meta); err != nil {
		return fmt.Errorf("decode feed meta: %w", err)
	}

	c.mu.Lock()
	if c.feedID == "" { // header missing; fall back to metadata body
		c.feedID = meta.FeedID
	}
	c.initialized = true
	c.mu.Unlock()

	remoteTXIDGauge.Set(float64(meta.TXID))

	c.logger.Debug("initialized http replica", "url", c.baseURL, "feed_id", meta.FeedID, "txid", meta.TXID)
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

	resp, err := c.get(ctx, c.baseURL+"/ltx?"+q.Encode(), nil)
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
		FeedID    string `json:"feed_id"`
		Level     int    `json:"level"`
		Truncated bool   `json:"truncated"`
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

	var header http.Header
	ranged := offset != 0 || size != 0
	if ranged {
		header = http.Header{}
		if size > 0 {
			header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, offset+size-1))
		} else {
			header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		}
	}

	resp, err := c.get(ctx, fileURL, header)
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

// get issues a GET request with auth applied. extraHeader may be nil.
func (c *ReplicaClient) get(ctx context.Context, rawURL string, extraHeader http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	for k, vs := range extraHeader {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	c.applyAuth(req)
	return c.httpClient.Do(req)
}

// applyAuth sets the Authorization header in bearer mode.
// The raw token is never logged.
func (c *ReplicaClient) applyAuth(req *http.Request) {
	if c.cfg.AuthMode == httpauth.ModeBearer {
		req.Header.Set("Authorization", "Bearer "+c.cfg.BearerToken)
	}
}

// verifyFeedID compares the response's feed identity header against the
// pinned identity, pinning lazily on first sight if Init was skipped. It
// returns *ErrFeedChanged on mismatch. A response with no header is not
// treated as a mismatch: intermediaries (proxies, load balancers) may answer
// without it, and misclassifying their errors as a feed change would force a
// spurious rebootstrap.
func (c *ReplicaClient) verifyFeedID(resp *http.Response) error {
	remote := resp.Header.Get(FeedIDHeader)
	if remote == "" {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.feedID == "" {
		c.feedID = remote
		return nil
	}
	if c.feedID != remote {
		return &ErrFeedChanged{Pinned: c.feedID, Remote: remote}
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

// PinFeedID pins an expected feed identity before any request is made,
// typically read back from a follower's feed-id sidecar file. Every
// subsequent response whose feed identity differs returns *ErrFeedChanged.
// Pinning overrides any previously learned identity.
func (c *ReplicaClient) PinFeedID(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.feedID = id
}

// FollowInterval returns the reconcile interval a restore-follow loop should
// use for this replica: the configured PollInterval, or 30 seconds.
func (c *ReplicaClient) FollowInterval() time.Duration {
	if c.cfg.PollInterval > 0 {
		return c.cfg.PollInterval
	}
	return DefaultBackoffCap
}
