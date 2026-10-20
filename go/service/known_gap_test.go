package service

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

func requireCompleteRefusal(t *testing.T, reader *wire.ApplicationHistoryReaderClient, target wire.ApplicationLogTarget, cursor string, want wire.CompleteLogOutcome) {
	t.Helper()
	page, err := reader.ReadComplete(target, cursor, 256, 65536)
	if err != nil || page.Outcome != want || len(page.Records) != 0 || page.Next != cursor || page.AtEnd {
		t.Fatalf("ReadComplete: outcome %s, rows %d, cursor unchanged %t, end %t, error %v; want %s", page.Outcome, len(page.Records), page.Next == cursor, page.AtEnd, err, want)
	}
}

func TestReadCompleteChecksKnownGapAtEndAndBehindCursor(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"earlier"}}, gapFixtureSegment{rows: []string{"current"}})
	_, endpoint := f.serve(t, appPermit())
	transport := waitingFrameClient(endpoint)
	reader := wire.NewApplicationHistoryReaderClient(transport).WithContext(t.Context())
	target := f.completeTarget()
	end, err := reader.ReadComplete(target, logstore.EndCursor, 64, 65536)
	if err != nil || end.Outcome != wire.CompleteLogOutcomePage || !end.AtEnd || len(end.Records) != 0 || end.Next == "" {
		t.Fatalf("clean empty end: %s, %d rows, end %t, error %v", end.Outcome, len(end.Records), end.AtEnd, err)
	}
	f.damage(t, 0)
	// This separate published reader discovers the earlier damage, after the
	// first complete request. The next call observes the live store's finding.
	legacy := wire.NewHistoryReaderClient(transport).WithContext(t.Context())
	if page, err := legacy.Read("", 64, 65536); err != nil || page.Outcome != wire.PageOutcomeGap || len(page.Records) != 0 {
		t.Fatalf("published reader discovering damage: %s, %d rows, error %v", page.Outcome, len(page.Records), err)
	}
	for _, cursor := range []string{"", end.Next, logstore.EndCursor} {
		requireCompleteRefusal(t, reader, target, cursor, wire.CompleteLogOutcomeGap)
	}
}

func TestReadCompleteDoesNotDiscoverDamagePastItsBoundedScan(t *testing.T) {
	prefix := make([]string, logstore.MaxHistoryScanRows)
	for i := range prefix {
		prefix[i] = "before"
	}
	f := seedGapService(t, gapFixtureSegment{rows: prefix}, gapFixtureSegment{rows: []string{"missing"}}, gapFixtureSegment{rows: []string{"after"}})
	_, endpoint := f.serve(t, appPermit())
	f.damage(t, 1)
	reader := wire.NewApplicationHistoryReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	target := f.completeTarget()
	first, err := reader.ReadComplete(target, "", 256, 65536)
	if err != nil || first.Outcome != wire.CompleteLogOutcomePage || len(first.Records) != logstore.MaxHistoryScanRows || first.AtEnd || first.Next == "" {
		t.Fatalf("bounded first page: %s, %d rows, end %t, error %v", first.Outcome, len(first.Records), first.AtEnd, err)
	}
	requireCompleteRefusal(t, reader, target, first.Next, wire.CompleteLogOutcomeGap)
	requireCompleteRefusal(t, reader, target, "", wire.CompleteLogOutcomeGap)
}

func TestReadCompleteChecksKnownGapBeforeScanOrEmitterOutcome(t *testing.T) {
	for _, tc := range []struct {
		name    string
		first   gapFixtureSegment
		without wire.CompleteLogOutcome
	}{
		{name: "corrupt", first: gapFixtureSegment{raw: []byte("{bad json}\n")}, without: wire.CompleteLogOutcomeCorrupt},
		{name: "record_too_large", first: gapFixtureSegment{raw: append(bytes.Repeat([]byte("x"), logstore.MaxHistoryScanBytes+1), '\n')}, without: wire.CompleteLogOutcomeRecordTooLarge},
		{name: "withheld", first: gapFixtureSegment{rows: []string{"withheld"}}, without: wire.CompleteLogOutcomeIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.first.stamp = -4 * time.Minute
			f := seedGapService(t, tc.first, gapFixtureSegment{rows: []string{"normal"}, stamp: -30 * time.Second},
				gapFixtureSegment{rows: []string{"after"}, stamp: -15 * time.Second})
			policy := appPermit()
			if tc.without == wire.CompleteLogOutcomeIncomplete {
				policy.Check = func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
					return make([]bool, len(q.Emitters)), nil
				}
			}
			sink, endpoint := f.serve(t, policy)
			transport := waitingFrameClient(endpoint)
			reader := wire.NewApplicationHistoryReaderClient(transport).WithContext(t.Context())
			target := f.completeTarget()
			requireCompleteRefusal(t, reader, target, "", tc.without)
			f.damage(t, 1)
			// Seek a private local reader to the middle member, past the
			// corrupt, oversized or withheld row used in the control above.
			if position, outcome := sink.SeekApplicationHistory(f.now.Add(-35 * time.Second)); position == "" || outcome != wire.PageOutcomeGap {
				t.Fatalf("the middle gap was not discovered: %q, %s", position, outcome)
			}
			requireCompleteRefusal(t, reader, target, "", wire.CompleteLogOutcomeGap)
		})
	}
}

func TestReadCompleteChecksRightsBeforeReportingKnownGap(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := "revoked_after_scan"
		if before {
			name = "revoked_before_scan"
		}
		t.Run(name, func(t *testing.T) {
			f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"missing"}, other: true, damaged: before},
				gapFixtureSegment{rows: []string{"after"}})
			var denied atomic.Bool
			var checks atomic.Int32
			denied.Store(before)
			f.report = func(err error) {
				if strings.Contains(err.Error(), filepath.Base(f.members[1])) {
					denied.Store(true)
				}
			}
			policy := appPermit()
			policy.Check = func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
				checks.Add(1)
				if denied.Load() {
					return nil, errNotPerson
				}
				return make([]bool, len(q.Emitters)), nil
			}
			_, endpoint := f.serve(t, policy)
			if !before {
				f.damage(t, 1)
			}
			reader := wire.NewApplicationHistoryReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
			requireCompleteRefusal(t, reader, f.completeTarget(), "", wire.CompleteLogOutcomeNotPermitted)
			want := int32(2)
			if before {
				want = 1
			}
			if !denied.Load() || checks.Load() != want {
				t.Fatalf("revocation observed %t, policy checks %d, want %d", denied.Load(), checks.Load(), want)
			}
		})
	}
}

func TestReadCompleteReportsOneKnownGapAcrossAppBoundaries(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"other app's row"}, damaged: true, other: true},
		gapFixtureSegment{rows: []string{"after"}})
	_, endpoint := f.serve(t, appPermit())
	transport := waitingFrameClient(endpoint)
	reader := wire.NewApplicationHistoryReaderClient(transport).WithContext(t.Context())
	observer := wire.NewApplicationHistoryObserverClient(transport).WithContext(t.Context())
	target := f.completeTarget()
	requireCompleteRefusal(t, reader, target, "", wire.CompleteLogOutcomeGap)
	read, err := reader.Read(target, "", 64, 65536)
	if err != nil || read.Outcome != wire.HistoryPageOutcomePage || read.AtEnd || len(read.Records) != 1 || read.Records[0].Msg != "before" {
		t.Fatalf("ordinary Read prefix: %s, rows %v, end %t, error %v", read.Outcome, read.Records, read.AtEnd, err)
	}
	observed, err := observer.Observe(target, "", 64, 65536, 0)
	if err != nil || observed.Outcome != wire.HistoryPageOutcomePage || observed.AtEnd || len(observed.Records) != 1 || observed.Records[0].Msg != "before" {
		t.Fatalf("ordinary Observe prefix: %s, rows %v, end %t, error %v", observed.Outcome, observed.Records, observed.AtEnd, err)
	}
}
