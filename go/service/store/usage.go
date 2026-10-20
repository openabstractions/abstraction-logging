package store

import (
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	"time"
)

// Usage snapshots the retained provider's owned segments and effective policy.
// Plain append-only sinks do not know an active retention budget.
func (s *FileSink) Usage() (wire.HistoryUsageResult, error) {
	s.mu.Lock()
	defer s.unlockTieredDiagnostics()
	unavailable := wire.HistoryUsageResult{Outcome: wire.HistoryUsageOutcomeUnavailable}
	if s.retention == nil || s.historyClosed || s.tiered == nil && s.f == nil {
		return unavailable, nil
	}
	if s.tiered != nil && s.tiered.legacyPending {
		return unavailable, nil
	}
	if s.retention.maxRetentionBounded && s.retention.policy.MaxRetention%time.Millisecond != 0 {
		return unavailable, nil // this wire cannot report the active budget exactly
	}
	segments, outcome := s.historySegmentsLocked()
	if outcome != wire.PageOutcomePage {
		return unavailable, nil
	}
	maxUse := s.retention.policy.MaxUse
	usage := &wire.HistoryUsage{}
	if t := s.tiered; t != nil {
		// The tiered reader always includes an active end position, even
		// when there is no file to append to yet.
		segments = segments[:len(segments)-1]
		usage.RetainedBytes = t.retainedActiveBytesLocked()
	}
	if s.retention.maxUseBounded {
		usage.MaxUse = &maxUse
	}
	if s.retention.maxRetentionBounded {
		milliseconds := s.retention.policy.MaxRetention.Milliseconds()
		usage.MaxRetentionMs = &milliseconds
	}
	for _, segment := range segments {
		if segment.info == nil {
			return unavailable, nil
		}
		bytes := max(segment.info.Size(), segment.observedBytes)
		if bytes < 0 || usage.RetainedBytes > (1<<63-1)-bytes {
			return unavailable, nil
		}
		usage.RetainedBytes += bytes
	}
	if usage.RetainedBytes > 0 {
		first, err := s.scanHistoryLocked("", 1, MaxHistoryScanBytes, 0)
		if err != nil {
			return unavailable, err
		}
		if first.Outcome == wire.PageOutcomeCorrupt || first.Outcome == wire.PageOutcomeRecordTooLarge {
			return wire.HistoryUsageResult{Outcome: wire.HistoryUsageOutcomeCorrupt}, nil
		}
		if first.Outcome != wire.PageOutcomePage || len(first.Rows) != 1 {
			return unavailable, nil
		}
		usage.Oldest = first.Rows[0].Record.Time
	}
	return wire.HistoryUsageResult{Outcome: wire.HistoryUsageOutcomeAvailable, Usage: usage}, nil
}
