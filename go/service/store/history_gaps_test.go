package store

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	cursorcodec "github.com/openabstractions/abstraction-watch/go/cursor"
)

func openGapHistory(t *testing.T, path string, now time.Time) *FileSink {
	t.Helper()
	var maxUse int64 = 64 << 20
	sink, err := OpenTieredFileSink(path, ResolvedLogsRetention{MaxUse: &maxUse}, TierPolicy{Now: func() time.Time { return now }, BatchInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sink.Close() })
	return sink
}

func gapHistoryPath(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rows")
	if err := os.Mkdir(path+".history", 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

func badHistoryCRC(data []byte) []byte {
	damaged := bytes.Clone(data)
	damaged[len(damaged)-8] ^= 0x80
	return damaged
}

func scanGapHistory(t *testing.T, sink *FileSink, cursor string) HistoryScan {
	t.Helper()
	result, err := sink.ScanApplicationHistory(cursor)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func requireGapHistory(t *testing.T, scan HistoryScan, wantSkip string) {
	t.Helper()
	if scan.Outcome != wire.PageOutcomeGap || len(scan.Rows) != 0 || scan.AtEnd || scan.SkipTo != wantSkip {
		t.Fatalf("scan outcome %s, rows %d, end %t, continuation %q, want gap to %q", scan.Outcome, len(scan.Rows), scan.AtEnd, scan.SkipTo, wantSkip)
	}
}

func TestSavedHistoryScanKeepsPrefixesAndSkipsPhysicalGapRuns(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kinds string
	}{
		{name: "first_damaged", kinds: "drrr"},
		{name: "middle_damaged", kinds: "rdrr"},
		{name: "terminal_damaged", kinds: "rrrd"},
		{name: "adjacent_damaged", kinds: "rddr"},
		{name: "removed_between_healthy", kinds: "rmrr"},
		{name: "removed_beside_damaged", kinds: "rmdr"},
		{name: "damaged_beside_removed", kinds: "rdmr"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := gapHistoryPath(t)
			now := time.Now().UTC().Truncate(time.Second)
			labels := []string{"row 1", "row 2", "row 3", "row 4"}
			var bases [4]int64
			var want []string
			var base int64
			firstGap, lastGap := -1, -1
			for i, kind := range tc.kinds {
				bases[i] = base
				line := recoveryRow(t, labels[i])
				disk := recoveryMember(t, line)
				if kind == 'r' {
					want = append(want, labels[i])
				} else {
					if firstGap < 0 {
						firstGap = i
					}
					lastGap = i
					if kind == 'd' {
						disk = badHistoryCRC(disk)
					}
				}
				if kind != 'm' {
					writeRecoverySegment(t, path+".history", base, disk, now.Add(-time.Hour))
				}
				base += int64(len(line))
			}
			sink := openGapHistory(t, path, now)
			end := scanGapHistory(t, sink, EndCursor)
			if end.Outcome != wire.PageOutcomePage || !end.AtEnd || end.Start == "" || !end.KnownGap {
				t.Fatalf("end position: %+v", end)
			}
			wantSkip := end.Start
			if lastGap+1 < len(bases) {
				wantSkip = sink.historyPosition(bases[lastGap+1])
			}
			skip, ok := (cursorcodec.Codec{Separator: ":"}).Parse(wantSkip)
			skipOffset, err := strconv.ParseInt(skip.Payload, 10, 64)
			if !ok || err != nil {
				t.Fatalf("invalid expected skip position %q: %v", wantSkip, err)
			}
			for _, start := range []string{"", sink.historyPosition(0)} {
				scan := scanGapHistory(t, sink, start)
				var got []string
				if firstGap > 0 {
					if scan.Outcome != wire.PageOutcomePage || scan.AtEnd || scan.Next != sink.historyPosition(bases[firstGap]) || len(scan.Rows) != firstGap {
						t.Fatalf("prefix from empty=%t: %+v", start == "", scan)
					}
					for _, row := range scan.Rows {
						got = append(got, row.Record.Msg)
					}
					scan = scanGapHistory(t, sink, scan.Next)
				}
				requireGapHistory(t, scan, wantSkip)
				// A one-position terminal gap's next position is already the active end.
				if inside := bases[lastGap] + 1; inside < skipOffset {
					requireGapHistory(t, scanGapHistory(t, sink, sink.historyPosition(inside)), wantSkip)
				}
				after := scanGapHistory(t, sink, scan.SkipTo)
				for _, row := range after.Rows {
					got = append(got, row.Record.Msg)
				}
				if after.Outcome != wire.PageOutcomePage || !after.AtEnd || !after.KnownGap || !slices.Equal(got, want) {
					t.Fatalf("rows on both sides: %q, want %q; terminal %s, at end %t", got, want, after.Outcome, after.AtEnd)
				}
			}
		})
	}
}

func TestSavedHistorySkipDoesNotReadItsDestination(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	writeRecoverySegment(t, archive, 0, badHistoryCRC(disk), now.Add(-3*time.Minute))
	next := writeRecoverySegment(t, archive, base, disk, now.Add(-2*time.Minute))
	writeRecoverySegment(t, archive, 2*base, disk, now.Add(-time.Minute))
	sink := openGapHistory(t, path, now)
	if err := os.WriteFile(next, badHistoryCRC(disk), 0o600); err != nil {
		t.Fatal(err)
	}
	first := scanGapHistory(t, sink, "")
	requireGapHistory(t, first, sink.historyPosition(base))
	sink.mu.Lock()
	blocked := sink.retention.segments[1].blocked
	sink.mu.Unlock()
	if blocked {
		t.Fatal("resolving the first gap inspected the next segment")
	}
	requireGapHistory(t, scanGapHistory(t, sink, first.SkipTo), sink.historyPosition(2*base))
}

func TestSavedHistorySeekBeforeIntoAndAfterGap(t *testing.T) {
	path := gapHistoryPath(t)
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	for i, age := range []time.Duration{-8 * time.Minute, -5 * time.Minute, -2 * time.Minute} {
		member := disk
		if i == 1 {
			member = badHistoryCRC(disk)
		}
		writeRecoverySegment(t, path+".history", int64(i)*base, member, now.Add(age))
	}
	sink := openGapHistory(t, path, now)
	for i, age := range []time.Duration{-8 * time.Minute, -5 * time.Minute, -2 * time.Minute} {
		position, outcome := sink.SeekApplicationHistory(now.Add(age))
		if position != sink.historyPosition(int64(i)*base) || outcome != wire.PageOutcomePage && (i != 1 || outcome != wire.PageOutcomeGap) {
			t.Fatalf("seek occurrence %d returned %q, %s", i, position, outcome)
		}
		scan := scanGapHistory(t, sink, position)
		if i == 1 {
			requireGapHistory(t, scan, sink.historyPosition(2*base))
		} else if scan.Outcome != wire.PageOutcomePage || len(scan.Rows) != 1 {
			t.Fatalf("seek occurrence %d scan: %+v", i, scan)
		}
	}
}

func TestSavedHistorySeekIntoRemovedGap(t *testing.T) {
	path := gapHistoryPath(t)
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	writeRecoverySegment(t, path+".history", 0, disk, now.Add(-8*time.Minute))
	writeRecoverySegment(t, path+".history", 2*base, disk, now.Add(-2*time.Minute))
	sink := openGapHistory(t, path, now)
	position, outcome := sink.SeekApplicationHistory(now.Add(-5 * time.Minute))
	if position != sink.historyPosition(base) || outcome != wire.PageOutcomeGap && outcome != wire.PageOutcomePage {
		t.Fatalf("seek into a removed interval: %q, %s", position, outcome)
	}
	requireGapHistory(t, scanGapHistory(t, sink, position), sink.historyPosition(2*base))
}

func TestSavedHistoryGapFromPreviouslyRetainedPrefix(t *testing.T) {
	path := gapHistoryPath(t)
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	old := writeRecoverySegment(t, path+".history", 0, disk, now.Add(-2*time.Hour))
	writeRecoverySegment(t, path+".history", base, disk, now)
	sink := openGapHistory(t, path, now)
	start := scanGapHistory(t, sink, "").Start
	if start == "" {
		t.Fatal("no original cursor")
	}
	if err := sink.SetRetention(LogsRetention{MaxUse: 64 << 20, MaxRetention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("retention did not remove the prefix: %v", err)
	}
	requireGapHistory(t, scanGapHistory(t, sink, start), sink.historyPosition(base))
	if fresh := scanGapHistory(t, sink, ""); fresh.Outcome != wire.PageOutcomePage || fresh.Start != sink.historyPosition(base) || len(fresh.Rows) != 1 || fresh.KnownGap {
		t.Fatalf("fresh cursor at the first retained row: %+v", fresh)
	}
}

func TestSavedHistoryGapInvalidatesCachedRowsUntilRestart(t *testing.T) {
	path := gapHistoryPath(t)
	now := time.Now().UTC().Truncate(time.Second)
	first := recoveryRow(t, "first")
	second := recoveryRow(t, "second")
	last := recoveryRow(t, "last")
	disk := recoveryMember(t, slices.Concat(first, second))
	base := int64(len(first) + len(second))
	stamp := now.Add(-2 * time.Minute)
	member := writeRecoverySegment(t, path+".history", 0, disk, stamp)
	writeRecoverySegment(t, path+".history", base, recoveryMember(t, last), now.Add(-time.Minute))
	sink := openGapHistory(t, path, now)
	page, err := sink.Read("", 1, 65536)
	if err != nil || page.Outcome != wire.PageOutcomePage || len(page.Records) != 1 || page.Records[0].Msg != "first" || page.Next == "" {
		t.Fatalf("initial page of the member: %+v, %v", page, err)
	}
	writeRecoverySegment(t, path+".history", 0, badHistoryCRC(disk), stamp.Add(time.Second))
	requireGapHistory(t, scanGapHistory(t, sink, page.Next), sink.historyPosition(base))
	if got, err := os.ReadFile(member); err != nil || !bytes.Equal(got, badHistoryCRC(disk)) {
		t.Fatalf("reading changed the damaged member: %v", err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	bad := openGapHistory(t, path, now)
	requireGapHistory(t, scanGapHistory(t, bad, page.Next), "")
	requireGapHistory(t, scanGapHistory(t, bad, ""), bad.historyPosition(base))
	writeRecoverySegment(t, path+".history", 0, disk, stamp)
	requireGapHistory(t, scanGapHistory(t, bad, ""), bad.historyPosition(base))
	if err := bad.Close(); err != nil {
		t.Fatal(err)
	}
	recovered := openGapHistory(t, path, now)
	pageAfterRestart := scanGapHistory(t, recovered, "")
	if pageAfterRestart.Outcome != wire.PageOutcomePage || pageAfterRestart.KnownGap || len(pageAfterRestart.Rows) != 3 || pageAfterRestart.Rows[1].Record.Msg != "second" {
		t.Fatalf("restored member after restart: %+v", pageAfterRestart)
	}
	requireGapHistory(t, scanGapHistory(t, recovered, pageAfterRestart.Start+"invalid"), "")
	requireGapHistory(t, scanGapHistory(t, recovered, recovered.historyPosition(1)), "")
}

func TestSavedHistoryNonGapRefusalsHaveNoContinuation(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  []byte
		want wire.PageOutcome
	}{
		{name: "corrupt", row: []byte("{bad json}\n"), want: wire.PageOutcomeCorrupt},
		{name: "too_large", row: append(bytes.Repeat([]byte("x"), MaxHistoryScanBytes+1), '\n'), want: wire.PageOutcomeRecordTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := gapHistoryPath(t)
			now := time.Now().UTC().Truncate(time.Second)
			writeRecoverySegment(t, path+".history", 0, recoveryMember(t, tc.row), now.Add(-time.Minute))
			writeRecoverySegment(t, path+".history", int64(len(tc.row)), recoveryMember(t, recoveryRow(t, "after refusal")), now)
			scan := scanGapHistory(t, openGapHistory(t, path, now), "")
			if scan.Outcome != tc.want || scan.SkipTo != "" || len(scan.Rows) != 0 {
				t.Fatalf("refusal got %s, %d rows, continuation %q", scan.Outcome, len(scan.Rows), scan.SkipTo)
			}
		})
	}
}
