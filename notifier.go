package litestream

import (
	"context"
	"errors"

	"github.com/superfly/ltx"
)

// ErrReplicaInvalidated indicates that the remote replica's history identity
// no longer matches the history the local materialization was built from.
// The follower must stop applying and rebootstrap from a fresh snapshot; it
// must never mix histories. Transport clients wrap this error when they
// detect an identity change.
var ErrReplicaInvalidated = errors.New("replica invalidated; rebootstrap required")

// ErrFollowResumeRejected indicates that a follow-mode restore found an
// existing database whose saved position cannot be validated against the
// remote history. Note that a saved TXID ahead of the latest periodic
// snapshot is a normal state after any L0 apply, but the resume validation
// rejects it (upstream issue #1385); supervisors of long-lived followers may
// treat this error as a safe-rebootstrap condition instead of a fatal one.
var ErrFollowResumeRejected = errors.New("follow resume rejected")

// Position is an advisory remote feed position.
type Position struct {
	FeedID string   `json:"feed_id"`
	TXID   ltx.TXID `json:"txid"`
}

// PositionNotifier is an optional capability of a ReplicaClient.
//
// Positions returns advisory position updates. The after function reports
// the follower's last durably applied TXID and is consulted at each
// (re)connect. The returned channel is buffered and coalesces updates by
// dropping when full; it closes when ctx is cancelled. Stream errors are
// handled internally with capped backoff plus jitter — a broken stream
// means fewer notifications, never replication failure. Notifications never
// advance follower state by themselves: correctness is owned by the
// follower's periodic reconciliation.
type PositionNotifier interface {
	Positions(ctx context.Context, after func() ltx.TXID) <-chan Position
}
