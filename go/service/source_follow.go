package service

import (
	"context"
	"errors"
	"sync"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// FollowSource reads under Read's largest bounds (source-reader@1).
const (
	followMaxRecords = 256
	followMaxBytes   = 65536
)

// errSourceFollowUnsupported: the source's platform offers no change
// notification for it. FollowSource answers unsupported.
var errSourceFollowUnsupported = errors.New("logging source: the platform offers no change notification for this source")

// errSourceFollowEnded: the platform's notification stopped by itself while
// callers waited on it.
var errSourceFollowEnded = errors.New("logging source: change notification ended")

// sourceFollower is an adapter that can wait on its platform's own change
// notification for its source. follow arms the notification, calls changed
// after every change the platform reports, and returns once armed; ended is
// called at most once, when the notification stops by itself. stop ends the
// notification and returns after its last call to changed. ctx bounds the
// arming only.
type sourceFollower interface {
	follow(ctx context.Context, changed func(), ended func(error)) (stop func(), err error)
}

// sourceFollow shares one platform notification among the callers waiting on
// one source. The first caller arms it, the last one stops it. Its gate wakes
// every waiter on each change the platform reports.
type sourceFollow struct {
	follower sourceFollower
	gate     *watch.Gate
	mu       sync.Mutex
	current  *sourceArming
}

// sourceArming is one armed notification and the callers holding it.
type sourceArming struct {
	stop  func()
	users int
	ended error
}

// acquire returns the source's armed notification, arming it for the first
// caller. An arming that ended by itself is replaced.
func (f *sourceFollow) acquire(ctx context.Context) (*sourceArming, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.current == nil || f.current.ended != nil {
		arming := &sourceArming{}
		stop, err := f.follower.follow(ctx, f.gate.Advance, func(err error) {
			if err == nil {
				err = errSourceFollowEnded
			}
			f.mu.Lock()
			if arming.ended == nil {
				arming.ended = err
			}
			f.mu.Unlock()
			f.gate.Advance()
		})
		if err != nil {
			return nil, err
		}
		arming.stop = stop
		f.current = arming
	}
	f.current.users++
	return f.current, nil
}

// release stops the notification after its last caller leaves.
func (f *sourceFollow) release(arming *sourceArming) {
	f.mu.Lock()
	arming.users--
	last := arming.users == 0
	if last && f.current == arming {
		f.current = nil
	}
	f.mu.Unlock()
	if last {
		arming.stop()
	}
}

func (f *sourceFollow) endedCause(arming *sourceArming) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return arming.ended
}

// cursorSource is the source a sealed cursor names, or "" when this service
// did not seal it.
func (s *SourceService) cursorSource(cursor string) string {
	if cursor == "" || len(cursor) > maxSourceCursorBytes {
		return ""
	}
	_, id := s.open(cursor)
	return id
}

// sourceRefusal carries a rights outcome out of a gate's Recheck.
type sourceRefusal struct{ outcome wire.HistoryPageOutcome }

func (sourceRefusal) Error() string { return "logging source: caller may no longer read the source" }

// followSource is Read that waits on the platform's notification for the
// cursor's source (source-reader@1 FollowSource). The exact source right is
// checked before native access and again after every wake.
func (r *receiver) followSource(cursor string, waitMs int64) (wire.SourcePage, error) {
	refuse := func(outcome wire.HistoryPageOutcome) (wire.SourcePage, error) {
		return wire.SourcePage{Outcome: outcome, Records: []wire.SourceRecord{}, Next: cursor}, nil
	}
	if waitMs < 0 || time.Duration(waitMs)*time.Millisecond > watch.MaxWait || cursor == "" {
		return refuse(wire.HistoryPageOutcomeInvalid)
	}
	if r.sources == nil || r.sourcePolicy == nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	sourceID := r.sources.cursorSource(cursor)
	if sourceID == "" {
		return refuse(wire.HistoryPageOutcomeGap)
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	peer, err := r.sourcePeer()
	if err != nil {
		return wire.SourcePage{}, err
	}
	if outcome := r.authorizeSource(peer, sourceID); outcome != wire.HistoryPageOutcomePage {
		return refuse(outcome)
	}
	follow := r.sources.follows[sourceID]
	if follow == nil {
		// A source with no platform notification answers entries it already
		// has, as Read does; it cannot wait for more.
		page, err := r.readSource(sourceID, cursor, followMaxRecords, followMaxBytes)
		if err != nil || page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) > 0 || !page.AtEnd {
			return page, err
		}
		return refuse(wire.HistoryPageOutcomeUnsupported)
	}
	// The notification is armed before the first read: a change landing
	// after that read wakes the wait.
	arming, err := follow.acquire(ctx)
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return wire.SourcePage{}, ctx.Err()
	case errors.Is(err, errSourceFollowUnsupported):
		return refuse(wire.HistoryPageOutcomeUnsupported)
	case errors.Is(err, ErrSourcePermissionDenied):
		return refuse(wire.HistoryPageOutcomeForbidden)
	default:
		r.reportSourceError(err)
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	defer follow.release(arming)
	var page wire.SourcePage
	outcome, err := follow.gate.Wait(ctx, time.Duration(waitMs)*time.Millisecond, watch.Probe{
		Read: func() (bool, error) {
			if cause := follow.endedCause(arming); cause != nil {
				return false, cause
			}
			var err error
			page, err = r.sources.Read(ctx, sourceID, cursor, followMaxRecords, followMaxBytes)
			if err != nil {
				return false, err
			}
			return page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) > 0 || !page.AtEnd, nil
		},
		Recheck: func() error {
			peer, err := r.sourcePeer()
			if err != nil {
				return err
			}
			if outcome := r.authorizeSource(peer, sourceID); outcome != wire.HistoryPageOutcomePage {
				return sourceRefusal{outcome}
			}
			return nil
		},
	})
	var refused sourceRefusal
	var serviceErr *wire.ServiceError
	switch {
	case err == nil:
	case errors.As(err, &refused):
		return refuse(refused.outcome)
	case errors.As(err, &serviceErr):
		return wire.SourcePage{}, err
	case ctx.Err() != nil:
		return wire.SourcePage{}, ctx.Err()
	case errors.Is(err, ErrSourcePermissionDenied):
		return refuse(wire.HistoryPageOutcomeForbidden)
	default:
		r.reportSourceError(err)
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	switch outcome {
	case watch.Answered:
		return page, nil
	case watch.Unchanged:
		return wire.SourcePage{Outcome: wire.HistoryPageOutcomePage, Records: []wire.SourceRecord{}, Next: cursor, AtEnd: true}, nil
	default:
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
}

// reportSourceError gives the host operator a source failure the caller
// sees as unavailable.
func (r *receiver) reportSourceError(err error) {
	if r.onError != nil {
		r.onError(err)
	}
}
