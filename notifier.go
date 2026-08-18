package litestream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/superfly/ltx"
)

// ErrFeedIdentity indicates that a remote feed's identity does not match the
// identity this follower expects. It is terminal: the follower must stop
// rather than retry, rebootstrap, or continue polling, because applying files
// from a different history would corrupt the local materialization.
var ErrFeedIdentity = errors.New("http replica feed identity mismatch")

// FeedIdentityError reports the expected and received feed identities of a
// fatal identity mismatch. Neither value is a credential.
type FeedIdentityError struct {
	Expected string
	Received string // empty means the header was missing
}

// Error implements the error interface.
func (e *FeedIdentityError) Error() string {
	if e.Received == "" {
		return fmt.Sprintf("feed identity header missing (expected %q)", e.Expected)
	}
	return fmt.Sprintf("feed identity mismatch: expected %q, received %q", e.Expected, e.Received)
}

// Unwrap allows errors.Is(err, ErrFeedIdentity).
func (e *FeedIdentityError) Unwrap() error { return ErrFeedIdentity }

// PositionWaiter is an optional capability of a ReplicaClient. WaitPosition
// blocks until the remote position exceeds after, the wait duration elapses,
// or ctx is cancelled. The returned TXID is advisory. The follow loop
// reconciles after EVERY return, error or not, so correctness never depends
// on this call's answer.
type PositionWaiter interface {
	WaitPosition(ctx context.Context, after ltx.TXID, wait time.Duration) (ltx.TXID, error)
}
