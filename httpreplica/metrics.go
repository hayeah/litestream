package httpreplica

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Follower-side metrics. These are deliberately label-free: labels must be
// bounded values only — never TXIDs, URLs, filenames, tokens, or error text —
// and a follower process tracks a single feed.
var (
	remoteTXIDGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "litestream_http_follow_remote_txid",
		Help: "Latest remote TXID observed via feed metadata or position events",
	})

	streamConnectedGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "litestream_http_follow_stream_connected",
		Help: "Whether the SSE position stream is currently connected (0 or 1)",
	})

	reconnectsCounter = promauto.NewCounter(prometheus.CounterOpts{
		Name: "litestream_http_follow_reconnects_total",
		Help: "Number of SSE position stream reconnections",
	})
)

var rebootstrapsCounter = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "litestream_http_follow_rebootstraps_total",
	Help: "Count of follower rebootstraps by reason.",
}, []string{"reason"})

// CountRebootstrap records a follower rebootstrap. The reason must be a
// bounded enum value (e.g. "feed_changed", "resume_rejected").
func CountRebootstrap(reason string) {
	rebootstrapsCounter.WithLabelValues(reason).Inc()
}
