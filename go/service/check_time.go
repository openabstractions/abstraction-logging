package service

import (
	"context"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// checkTime is how long each permission check of a call may take: the
// caller's timeout_ms. A call without one has no limit of its own (0).
type checkTime time.Duration

// callCheckTime reads the caller's timeout_ms from frame. ctx gives the
// values; its own deadline and cancel are left out.
func callCheckTime(ctx context.Context, frame []byte) checkTime {
	timed, cancel := wire.CallContext(context.WithoutCancel(ctx), frame)
	defer cancel()
	if deadline, ok := timed.Deadline(); ok {
		return checkTime(max(time.Until(deadline), 0))
	}
	return 0
}

// bound is ctx ending also after the caller's time from now. A wake that
// rechecks after a long wait gets the same time again.
func (c checkTime) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if c == 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, time.Duration(c))
}

// checkedHistory runs policy under check's time.
func checkedHistory(check checkTime, policy HistoryPolicy) HistoryPolicy {
	if policy == nil {
		return nil
	}
	return func(ctx context.Context, peer *identity.Peer) error {
		bounded, stop := check.bound(ctx)
		defer stop()
		return policy(bounded, peer)
	}
}

// checkedSource runs policy under check's time.
func checkedSource(check checkTime, policy SourcePolicy) SourcePolicy {
	if policy == nil {
		return nil
	}
	return func(ctx context.Context, peer *identity.Peer, action, resource string) error {
		bounded, stop := check.bound(ctx)
		defer stop()
		return policy(bounded, peer, action, resource)
	}
}

// checkedApplication runs policy's Check under check's time.
func checkedApplication(check checkTime, policy ApplicationHistoryPolicy) ApplicationHistoryPolicy {
	if policy.Check == nil {
		return policy
	}
	inner := policy.Check
	policy.Check = func(ctx context.Context, peer *identity.Peer, query ApplicationHistoryQuery) ([]bool, error) {
		bounded, stop := check.bound(ctx)
		defer stop()
		return inner(bounded, peer, query)
	}
	return policy
}

// checkedMilestone runs keep under check's time.
func checkedMilestone(check checkTime, keep func(context.Context, *identity.Peer, string) bool) func(context.Context, *identity.Peer, string) bool {
	if keep == nil {
		return nil
	}
	return func(ctx context.Context, peer *identity.Peer, message string) bool {
		bounded, stop := check.bound(ctx)
		defer stop()
		return keep(bounded, peer, message)
	}
}
