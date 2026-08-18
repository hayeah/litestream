package httpfeed

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metric label values are always bounded: feed names come from static
// configuration, routes are a fixed enum ("meta", "list", "file", "events"),
// and auth modes are a fixed enum. TXIDs, URLs, filenames, tokens, and error
// text must never appear as label values.
var (
	positionTXIDGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_http_feed_position_txid",
		Help: "Maximum level 0 TXID currently published by the feed",
	}, []string{"feed"})

	eventConnectionsGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_http_feed_event_connections",
		Help: "Current number of connected SSE event streams",
	}, []string{"feed"})

	eventsTotalCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_http_feed_events_total",
		Help: "Total number of position events written to SSE streams",
	}, []string{"feed"})

	requestsTotalCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_http_feed_requests_total",
		Help: "Total number of requests served, by route class",
	}, []string{"feed", "route"})

	responseBytesCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_http_feed_response_bytes_total",
		Help: "Total number of response body bytes written, by route class",
	}, []string{"feed", "route"})

	authFailuresCounterVec = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "litestream_http_feed_auth_failures_total",
		Help: "Total number of requests rejected by authentication",
	}, []string{"feed"})

	authModeInfoGaugeVec = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "litestream_http_feed_auth_mode_info",
		Help: "Configured authentication mode per feed (value is always 1)",
	}, []string{"feed", "mode"})
)
