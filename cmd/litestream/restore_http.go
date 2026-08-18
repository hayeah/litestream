package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/httpreplica"
)

// prepareHTTPFollow applies HTTP-follower specifics before a restore runs:
// the longer default reconcile interval, feed identity pinning from the
// <db>-feed sidecar, and sidecar persistence after a successful Init.
func prepareHTTPFollow(ctx context.Context, hc *httpreplica.ReplicaClient, opt *litestream.RestoreOptions, followIntervalSet bool) error {
	if opt.Follow && !followIntervalSet {
		opt.FollowInterval = hc.FollowInterval()
	}

	if !opt.Follow {
		// One-shot restores pin identity for the duration of the run only.
		return hc.Init(ctx)
	}

	feedPath := opt.OutputPath + "-feed"
	if buf, err := os.ReadFile(feedPath); err == nil {
		hc.PinFeedID(strings.TrimSpace(string(buf)))
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read feed id sidecar: %w", err)
	}

	// Init verifies a pinned identity against the server and returns
	// ErrFeedChanged (wrapping ErrReplicaInvalidated) on mismatch, which
	// the caller turns into a clean rebootstrap.
	if err := hc.Init(ctx); err != nil {
		return err
	}

	if err := os.WriteFile(feedPath, []byte(hc.FeedID()+"\n"), 0o644); err != nil {
		return fmt.Errorf("write feed id sidecar: %w", err)
	}
	return nil
}

// moveAsideStale renames a database and its sidecar files with a timestamped
// suffix so a fresh materialization can be built without mixing histories.
// The old database remains on disk for inspection or manual recovery.
func moveAsideStale(path string) error {
	suffix := fmt.Sprintf(".stale-%d", time.Now().Unix())
	for _, p := range []string{path, path + "-txid", path + "-feed", path + "-wal", path + "-shm", path + "-journal"} {
		if _, err := os.Stat(p); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("stat %s: %w", p, err)
		}
		if err := os.Rename(p, p+suffix); err != nil {
			return fmt.Errorf("move stale %s: %w", p, err)
		}
	}
	return nil
}
