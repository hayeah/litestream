// Package httpfeed serves a read-only HTTP view of a Litestream LTX file
// replica, plus an advisory Server-Sent-Events position stream for
// "restore -f" followers.
//
// The protocol is documented in docs/http-replica.md. The server reads
// exclusively through a file.ReplicaClient rooted at each feed's configured
// replica path and validates every request path against the configured feed
// set and the strict LTX filename grammar before touching the filesystem.
// No mutation of any kind is reachable through the feed listener.
package httpfeed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"sync"
	"time"

	"github.com/benbjohnson/litestream/httpauth"
)

// Default configuration values.
const (
	DefaultMaxEventConns  = 64
	DefaultHeartbeatEvery = 15 * time.Second
	DefaultMaxListEntries = 8192
)

// shutdownTimeout bounds how long Close waits for in-flight requests after
// signaling SSE streams to end.
const shutdownTimeout = 5 * time.Second

// feedNameRegex is the strict grammar for feed names, both in configuration
// and in request URLs.
var feedNameRegex = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// Config configures a feed server.
type Config struct {
	// Addr is the TCP listen address. The host must be a literal,
	// non-wildcard address unless AllowPublicBind is set.
	Addr string

	// AllowPublicBind permits wildcard listen addresses ("", "0.0.0.0",
	// "::"). It must be an explicit, deliberate choice.
	AllowPublicBind bool

	// Feeds is the set of feeds to serve. At least one feed is required.
	Feeds []FeedConfig

	// MaxEventConns caps concurrent SSE event streams per feed; excess
	// connections receive 503. Defaults to DefaultMaxEventConns.
	MaxEventConns int

	// HeartbeatEvery is the idle SSE heartbeat interval. Defaults to
	// DefaultHeartbeatEvery.
	HeartbeatEvery time.Duration

	// MaxListEntries caps the number of entries returned by the listing
	// endpoint; a capped listing sets "truncated". Defaults to
	// DefaultMaxListEntries.
	MaxListEntries int

	// Logger is the server logger. Defaults to slog.Default().
	Logger *slog.Logger
}

// FeedConfig configures a single served feed.
type FeedConfig struct {
	// Name is the feed name in request URLs. It must match
	// ^[a-z0-9][a-z0-9-]{0,63}$ and be unique within the server.
	Name string

	// ReplicaPath is the root of the file replica served by this feed.
	ReplicaPath string

	// AuthMode is the required, explicit authentication mode.
	AuthMode httpauth.Mode

	// TokenDigestsPath is the JSON token digest file for bearer auth.
	TokenDigestsPath string
}

// Server serves configured feeds over HTTP. It is read-only by
// construction: no handler can mutate the underlying replica.
type Server struct {
	addr           string
	heartbeatEvery time.Duration
	maxListEntries int

	feeds  map[string]*feed
	logger *slog.Logger

	mu         sync.Mutex
	started    bool
	ln         net.Listener
	httpServer *http.Server
	cancel     context.CancelFunc
	wg         sync.WaitGroup
}

// NewServer validates config and returns an unstarted server. Bearer feeds
// load their token digest files here so misconfiguration fails at startup,
// not on first request.
func NewServer(config Config) (*Server, error) {
	if err := validateBindAddr(config.Addr, config.AllowPublicBind); err != nil {
		return nil, err
	}
	if len(config.Feeds) == 0 {
		return nil, errors.New("at least one feed required")
	}

	maxEventConns := config.MaxEventConns
	if maxEventConns <= 0 {
		maxEventConns = DefaultMaxEventConns
	}
	heartbeatEvery := config.HeartbeatEvery
	if heartbeatEvery <= 0 {
		heartbeatEvery = DefaultHeartbeatEvery
	}
	maxListEntries := config.MaxListEntries
	if maxListEntries <= 0 {
		maxListEntries = DefaultMaxListEntries
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.WithGroup("httpfeed")

	s := &Server{
		addr:           config.Addr,
		heartbeatEvery: heartbeatEvery,
		maxListEntries: maxListEntries,
		feeds:          make(map[string]*feed, len(config.Feeds)),
		logger:         logger,
	}

	for _, fc := range config.Feeds {
		if !feedNameRegex.MatchString(fc.Name) {
			return nil, fmt.Errorf("invalid feed name %q", fc.Name)
		}
		if _, ok := s.feeds[fc.Name]; ok {
			return nil, fmt.Errorf("duplicate feed name %q", fc.Name)
		}
		if fc.ReplicaPath == "" {
			return nil, fmt.Errorf("feed %q: replica path required", fc.Name)
		}
		if err := httpauth.ValidateMode(fc.AuthMode); err != nil {
			return nil, fmt.Errorf("feed %q: %w", fc.Name, err)
		}

		var verifier *httpauth.Verifier
		if fc.AuthMode == httpauth.ModeBearer {
			if fc.TokenDigestsPath == "" {
				return nil, fmt.Errorf("feed %q: token digests path required for bearer auth", fc.Name)
			}
			v, err := httpauth.LoadDigests(fc.TokenDigestsPath)
			if err != nil {
				return nil, fmt.Errorf("feed %q: %w", fc.Name, err)
			}
			verifier = v
		}

		s.feeds[fc.Name] = newFeed(fc.Name, fc.ReplicaPath, fc.AuthMode, verifier, maxEventConns, logger)
	}

	return s, nil
}

// Start ensures each feed's persisted identity, begins watching feed
// positions, and starts serving on the configured address. It returns once
// the listener is established; serving continues in the background until
// Close or ctx cancellation.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("httpfeed: server already started")
	}

	for _, f := range s.feeds {
		if err := f.ensureID(); err != nil {
			return err
		}
		authModeInfoGaugeVec.WithLabelValues(f.name, string(f.authMode)).Set(1)
		if f.authMode == httpauth.ModeNone {
			s.logger.Warn("feed served without application credentials; the transport is the entire security boundary", "feed", f.name)
		}
		if err := f.refreshPosition(ctx); err != nil {
			s.logger.Warn("initial position refresh failed", "feed", f.name, "error", err)
		}
	}

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("httpfeed: listen: %w", err)
	}
	s.ln = ln

	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	for _, f := range s.feeds {
		s.wg.Add(1)
		go func(f *feed) {
			defer s.wg.Done()
			f.watch(ctx)
		}(f)
	}

	s.httpServer = &http.Server{
		Handler:           http.HandlerFunc(s.serveHTTP),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Error("serve failed", "error", err)
		}
	}()

	s.started = true
	s.logger.Info("http feed server listening", "addr", ln.Addr().String(), "feeds", len(s.feeds))
	return nil
}

// Addr returns the bound listen address once started, otherwise the
// configured address.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return s.addr
	}
	return s.ln.Addr().String()
}

// Close shuts the server down cleanly: SSE streams are signaled to end and
// in-flight requests are drained, bounded by shutdownTimeout. Close is safe
// to call on an unstarted server.
func (s *Server) Close() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	cancel, httpServer := s.cancel, s.httpServer
	s.mu.Unlock()

	cancel() // ends SSE streams & position watchers

	ctx, cancelTimeout := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelTimeout()
	err := httpServer.Shutdown(ctx)
	if err != nil {
		_ = httpServer.Close()
	}

	s.wg.Wait()
	return err
}

// validateBindAddr refuses wildcard listen addresses unless explicitly
// permitted: serving a whole replica on all interfaces must be a deliberate
// choice, never a default.
func validateBindAddr(addr string, allowPublicBind bool) error {
	if addr == "" {
		return errors.New("listen address required")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}
	if allowPublicBind {
		return nil
	}
	if host == "" {
		return fmt.Errorf("wildcard listen address %q refused; set AllowPublicBind to serve on all interfaces", addr)
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return fmt.Errorf("wildcard listen address %q refused; set AllowPublicBind to serve on all interfaces", addr)
	}
	return nil
}
