package httpreplica

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/superfly/ltx"

	"github.com/benbjohnson/litestream"
)

// errEventsUnavailable marks a 404 from the events endpoint: the server does
// not provide SSE. The notifier logs once and degrades to no notifications,
// retrying occasionally in case the server upgrades.
var errEventsUnavailable = errors.New("events endpoint unavailable")

// Positions implements litestream.PositionNotifier.
//
// A single goroutine connects the SSE stream with after=<after()>, forwards
// parsed position events into the returned buffered(1) channel (coalescing by
// dropping when full), and reconnects with capped exponential backoff plus
// jitter. The channel closes when ctx is cancelled.
//
// The notifier does not verify feed identity; the read path owns that.
// Notifications are advisory: a broken stream means fewer notifications,
// never replication failure.
func (c *ReplicaClient) Positions(ctx context.Context, after func() ltx.TXID) <-chan litestream.Position {
	ch := make(chan litestream.Position, 1)

	if c.cfg.EventStream != nil && !*c.cfg.EventStream {
		go func() {
			<-ctx.Done()
			close(ch)
		}()
		return ch
	}

	go c.streamPositions(ctx, after, ch)
	return ch
}

// streamPositions runs the connect/parse/backoff loop until ctx is done.
func (c *ReplicaClient) streamPositions(ctx context.Context, after func() ltx.TXID, ch chan<- litestream.Position) {
	defer close(ch)

	backoff := c.backoffInitial
	connects := 0
	loggedUnavailable := false

	for {
		if ctx.Err() != nil {
			return
		}

		connectedAt := time.Now()
		err := c.streamOnce(ctx, after, ch, &connects)
		if ctx.Err() != nil {
			return
		}

		var wait time.Duration
		if errors.Is(err, errEventsUnavailable) {
			if !loggedUnavailable {
				c.logger.Info("events endpoint unavailable; degrading to reconciliation-only follow", "url", c.baseURL)
				loggedUnavailable = true
			}
			wait = c.cfg.PollInterval
			if wait <= 0 {
				wait = c.backoffCap
			}
		} else {
			if err != nil && !errors.Is(err, io.EOF) {
				c.logger.Debug("event stream disconnected", "err", err)
			}
			// A connection that stayed up long enough proves the route is
			// healthy again; reset the backoff.
			if time.Since(connectedAt) >= c.stableConnDuration {
				backoff = c.backoffInitial
			}
			wait = jitter(backoff)
			backoff = min(backoff*2, c.backoffCap)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// streamOnce establishes one SSE connection and pumps events until the
// stream breaks or ctx is cancelled.
func (c *ReplicaClient) streamOnce(ctx context.Context, after func() ltx.TXID, ch chan<- litestream.Position, connects *int) error {
	header := http.Header{}
	header.Set("Accept", "text/event-stream")

	resp, err := c.get(ctx, c.baseURL+"/events?after="+after().String(), header)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return errEventsUnavailable
	default:
		return responseError("connect event stream", resp)
	}

	*connects++
	if *connects > 1 {
		reconnectsCounter.Inc()
	}
	streamConnectedGauge.Set(1)
	defer streamConnectedGauge.Set(0)

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 4096), 1<<20)

	var eventType string
	var data strings.Builder

	dispatch := func() {
		defer func() {
			eventType = ""
			data.Reset()
		}()
		if eventType != "position" || data.Len() == 0 {
			return
		}

		var pos litestream.Position
		if err := json.Unmarshal([]byte(data.String()), &pos); err != nil {
			c.logger.Debug("ignoring malformed position event", "err", err)
			return
		}

		remoteTXIDGauge.Set(float64(pos.TXID))

		// Coalesce: drop when the receiver is behind. Notifications carry
		// no data needed for correctness.
		select {
		case ch <- pos:
		default:
		}
	}

	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")

		switch {
		case line == "": // blank line dispatches the pending event
			dispatch()
		case strings.HasPrefix(line, ":"): // comment (e.g. heartbeat)
		default:
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				eventType = value
			case "data":
				if data.Len() > 0 {
					data.WriteByte('\n')
				}
				data.WriteString(value)
			case "id":
				// Ignored: the after query parameter always wins on
				// reconnect, so Last-Event-ID resume is unnecessary.
			default:
				// Unknown fields are ignored per the SSE format.
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read event stream: %w", err)
	}
	return io.EOF
}

// jitter returns a random duration in [d/2, d].
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	half := d / 2
	return half + rand.N(d-half+1)
}
