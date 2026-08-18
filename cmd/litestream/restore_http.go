package main

import (
	"context"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/httpreplica"
)

// prepareHTTPFollow applies HTTP-replica specifics before a restore runs:
// the longer default reconcile interval (position long-polls cover the
// latency), and an early metadata fetch that verifies the configured feed
// identity — or pins the server's identity in memory when none is
// configured. An identity mismatch fails here, before any file is touched.
func prepareHTTPFollow(ctx context.Context, hc *httpreplica.ReplicaClient, opt *litestream.RestoreOptions, followIntervalSet bool) error {
	if opt.Follow && !followIntervalSet {
		opt.FollowInterval = hc.FollowInterval()
	}
	return hc.Init(ctx)
}
