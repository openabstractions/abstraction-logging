package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func TestKnownSavedHistoryGapUsesLiveRosterAfterScan(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	for i := range 3 {
		writeRecoverySegment(t, archive, int64(i)*base, disk, now.Add(-time.Minute))
	}
	sink := openGapHistory(t, path, now)
	if before := scanGapHistory(t, sink, EndCursor); before.KnownGap || !before.AtEnd {
		t.Fatalf("no gap before damage: %+v", before)
	}
	writeRecoverySegment(t, archive, base, badHistoryCRC(disk), now.Add(-30*time.Second))
	// This scan copies the roster, reads one healthy row, and discovers the
	// next member's damage before returning the prefix. A flag from before
	// the scan or from its copy of the entries would still be false.
	first := scanGapHistory(t, sink, "")
	if first.Outcome != wire.PageOutcomePage || !first.KnownGap || first.AtEnd || first.SkipTo != "" || len(first.Rows) != 1 || first.Next != sink.historyPosition(base) {
		t.Fatalf("prefix that discovers damage: %+v", first)
	}
	gap := scanGapHistory(t, sink, first.Next)
	requireGapHistory(t, gap, sink.historyPosition(2*base))
	if !gap.KnownGap {
		t.Fatal("gap refusal lost the live observation")
	}
	if refused := scanGapHistory(t, sink, "foreign:0"); !refused.KnownGap || refused.Outcome != wire.PageOutcomeGap || refused.SkipTo != "" {
		t.Fatalf("foreign position changed the native outcome or observation: %+v", refused)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	if closed := scanGapHistory(t, sink, ""); closed.KnownGap || closed.Outcome != wire.PageOutcomeUnavailable {
		t.Fatalf("closed store reported a current gap: %+v", closed)
	}
}

func TestKnownSavedHistoryGapReadLeavesChangedMetadataAndIndexAlone(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	stamp := now.Add(-2 * time.Minute)
	row := recoveryRow(t, "fixture row")
	first := recoveryMember(t, bytes.Repeat(row, 2))
	member := writeRecoverySegment(t, archive, 0, first, stamp)
	base := int64(2 * len(row))
	writeRecoverySegment(t, archive, base, recoveryMember(t, row), now.Add(-time.Minute))
	sink := openGapHistory(t, path, now)
	index := filepath.Join(archive, indexName(0))
	indexBytes, err := os.ReadFile(index)
	if err != nil {
		t.Fatal(err)
	}
	indexInfo, err := os.Stat(index)
	if err != nil {
		t.Fatal(err)
	}
	page, err := sink.Read("", 1, 65536)
	if err != nil || page.Outcome != wire.PageOutcomePage || len(page.Records) != 1 || page.Next == "" {
		t.Fatalf("initial page of the member: %+v, %v", page, err)
	}
	// The underlying member still has valid bytes. Its write time no longer
	// matches the observation that the store's cached rows belong to.
	changed := stamp.Add(time.Second)
	if err := os.Chtimes(member, changed, changed); err != nil {
		t.Fatal(err)
	}
	memberInfo, err := os.Stat(member)
	if err != nil {
		t.Fatal(err)
	}
	if !memberInfo.ModTime().Equal(changed) {
		t.Fatalf("test member still has its original write time: %v", memberInfo.ModTime())
	}
	for range 2 {
		scan := scanGapHistory(t, sink, page.Next)
		requireGapHistory(t, scan, sink.historyPosition(base))
		if !scan.KnownGap {
			t.Fatal("changed cached member was not marked blocked")
		}
	}
	for _, file := range []struct {
		path string
		info os.FileInfo
		data []byte
	}{{member, memberInfo, first}, {index, indexInfo, indexBytes}} {
		got, err := os.ReadFile(file.path)
		if err != nil || !bytes.Equal(got, file.data) {
			t.Fatalf("reading the gap changed %s bytes: %v", filepath.Base(file.path), err)
		}
		info, err := os.Stat(file.path)
		if err != nil || !os.SameFile(info, file.info) || !info.ModTime().Equal(file.info.ModTime()) || info.Mode() != file.info.Mode() {
			t.Fatalf("reading the gap changed %s metadata: %v", filepath.Base(file.path), err)
		}
	}
}

func TestKnownSavedHistoryGapDoesNotDiscoverPastBoundedPage(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	first := bytes.Repeat(row, MaxHistoryScanRows+1)
	writeRecoverySegment(t, archive, 0, recoveryMember(t, first), now.Add(-time.Minute))
	base := int64(len(first))
	disk := recoveryMember(t, row)
	const members = 48
	for i := range members {
		writeRecoverySegment(t, archive, base+int64(i*len(row)), disk, now.Add(-time.Minute))
	}
	sink := openGapHistory(t, path, now)
	far := base + int64((members-2)*len(row))
	writeRecoverySegment(t, archive, far, badHistoryCRC(disk), now.Add(-30*time.Second))
	page := scanGapHistory(t, sink, "")
	if page.Outcome != wire.PageOutcomePage || page.KnownGap || len(page.Rows) != MaxHistoryScanRows || page.AtEnd || page.SkipTo != "" {
		t.Fatalf("bounded scan discovered a farther file: outcome %s, gap %t, %d rows, end %t, skip %q", page.Outcome, page.KnownGap, len(page.Rows), page.AtEnd, page.SkipTo)
	}
	gap := scanGapHistory(t, sink, sink.historyPosition(far))
	requireGapHistory(t, gap, sink.historyPosition(far+int64(len(row))))
	if !gap.KnownGap {
		t.Fatal("positioned read did not discover the farther gap")
	}
}

func TestKnownSavedHistoryGapCollectionAndReopen(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	for i, age := range []time.Duration{-45 * time.Minute, -3 * time.Hour, -2 * time.Minute} {
		writeRecoverySegment(t, archive, int64(i)*base, disk, now.Add(age))
	}
	sink := openGapHistory(t, path, now)
	setAge := func(s *FileSink, age time.Duration) {
		t.Helper()
		if err := s.SetRetention(LogsRetention{MaxUse: 64 << 20, MaxRetention: age}); err != nil {
			t.Fatal(err)
		}
	}
	observe := func(s *FileSink, known bool) {
		t.Helper()
		if scan := scanGapHistory(t, s, EndCursor); scan.KnownGap != known || !scan.AtEnd || len(scan.Rows) != 0 {
			t.Fatalf("empty terminal scan: %+v, want known gap %t", scan, known)
		}
	}
	observe(sink, false)
	setAge(sink, 2*time.Hour)
	observe(sink, true)
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openGapHistory(t, path, now)
	observe(reopened, true)
	setAge(reopened, 10*time.Minute)
	observe(reopened, false)
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	observe(openGapHistory(t, path, now), false)
}

func TestKnownSavedHistoryGapBeforeAnEmptyActiveSegment(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	writeRecoverySegment(t, archive, 0, disk, now.Add(-time.Minute))
	old := writeRecoverySegment(t, archive, base, disk, now.Add(-2*time.Hour))
	sink := openGapHistory(t, path, now)
	if err := sink.SetRetention(LogsRetention{MaxUse: 64 << 20, MaxRetention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatalf("retention did not remove the last sealed file: %v", err)
	}
	page := scanGapHistory(t, sink, "")
	if !page.KnownGap || page.AtEnd || len(page.Rows) != 1 || page.Next != sink.historyPosition(base) {
		t.Fatalf("prefix before the terminal gap: %+v", page)
	}
	end := scanGapHistory(t, sink, EndCursor)
	if !end.KnownGap || !end.AtEnd || len(end.Rows) != 0 {
		t.Fatalf("empty active end: %+v", end)
	}
	requireGapHistory(t, scanGapHistory(t, sink, page.Next), end.Start)
}

func TestKnownSavedHistoryGapInReservedRangeAfterRepair(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "repaired row")
	disk := recoveryMember(t, row)
	writeRecoverySegment(t, archive, 0, badHistoryCRC(disk), now.Add(-time.Minute))
	sink := openGapHistory(t, path, now)
	if err := sink.Write(tierRecord(LevelWarn, "anchor after the reservation")); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	writeRecoverySegment(t, archive, 0, disk, now.Add(-time.Minute))
	reopened := openGapHistory(t, path, now)
	page := scanGapHistory(t, reopened, "")
	if !page.KnownGap || page.AtEnd || len(page.Rows) != 1 || page.Rows[0].Record.Msg != "repaired row" {
		t.Fatalf("repaired row should precede the rest of the reserved range: %+v", page)
	}
	gap := scanGapHistory(t, reopened, page.Next)
	if gap.Outcome != wire.PageOutcomeGap || !gap.KnownGap || gap.SkipTo == "" {
		t.Fatalf("reserved range after repair: %+v", gap)
	}
	after := scanGapHistory(t, reopened, gap.SkipTo)
	if len(after.Rows) != 1 || after.Rows[0].Record.Msg != "anchor after the reservation" || !after.KnownGap || !after.AtEnd {
		t.Fatalf("surviving anchor after the reservation: %+v", after)
	}
}

func TestKnownSavedHistoryGapFromLostPlainSegment(t *testing.T) {
	for _, entry := range []struct {
		name        string
		replacement bool
		seekFirst   bool
	}{
		{name: "scan_missing"},
		{name: "scan_replaced", replacement: true},
		{name: "seek_missing", seekFirst: true},
		{name: "seek_replaced", replacement: true, seekFirst: true},
	} {
		t.Run(entry.name, func(t *testing.T) {
			path := gapHistoryPath(t)
			archive := path + ".history"
			row := recoveryRow(t, "fixture row")
			target := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			var names []string
			for i := range 3 {
				name := filepath.Join(archive, fmt.Sprintf("%020d.jsonl", i*len(row)))
				if err := os.WriteFile(name, row, 0o600); err != nil {
					t.Fatal(err)
				}
				at := target.Add(time.Duration(i-1) * time.Hour)
				if err := os.Chtimes(name, at, at); err != nil {
					t.Fatal(err)
				}
				names = append(names, name)
			}
			sink, err := OpenRetainedFileSink(path, LogsRetention{MaxUse: 64 << 20})
			if err != nil {
				t.Fatal(err)
			}
			defer sink.Close()
			other := filepath.Join(archive, "replacement")
			if entry.replacement {
				if err := os.WriteFile(other, row, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Remove(names[1]); err != nil {
				t.Fatal(err)
			}
			if entry.replacement {
				if err := os.Rename(other, names[1]); err != nil {
					t.Fatal(err)
				}
			}
			if entry.seekFirst {
				pos, outcome := sink.SeekApplicationHistory(target)
				if outcome != wire.PageOutcomeGap || pos != sink.historyPosition(int64(len(row))) {
					t.Fatalf("seek did not position the lost plain segment: %q, %v", pos, outcome)
				}
				end := scanGapHistory(t, sink, EndCursor)
				if !end.KnownGap || end.Outcome != wire.PageOutcomePage || !end.AtEnd {
					t.Fatalf("seek did not retain the newly discovered gap: %+v", end)
				}
				gap := scanGapHistory(t, sink, pos)
				requireGapHistory(t, gap, sink.historyPosition(int64(2*len(row))))
			}
			first := scanGapHistory(t, sink, "")
			if first.Outcome != wire.PageOutcomePage || !first.KnownGap || first.AtEnd || len(first.Rows) != 1 {
				t.Fatalf("healthy prefix before lost plain segment: %+v", first)
			}
			gap := scanGapHistory(t, sink, first.Next)
			requireGapHistory(t, gap, sink.historyPosition(int64(2*len(row))))
			if !gap.KnownGap {
				t.Fatal("lost plain segment was not retained as blocked")
			}
			if after := scanGapHistory(t, sink, gap.SkipTo); after.Outcome != wire.PageOutcomePage || !after.AtEnd || !after.KnownGap || len(after.Rows) != 1 {
				t.Fatalf("healthy tail after lost plain segment: %+v", after)
			}
		})
	}
}

func TestKnownSavedHistoryGapConcurrentScansWritesAndCollection(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	now := time.Now().UTC().Truncate(time.Second)
	row := recoveryRow(t, "fixture row")
	disk := recoveryMember(t, row)
	base := int64(len(row))
	writeRecoverySegment(t, archive, 0, disk, now.Add(-2*time.Hour))
	writeRecoverySegment(t, archive, base, disk, now.Add(-3*time.Minute))
	writeRecoverySegment(t, archive, 2*base, disk, now.Add(-2*time.Minute))
	sink := openGapHistory(t, path, now)
	if first := scanGapHistory(t, sink, EndCursor); first.KnownGap {
		t.Fatal("fixture starts with a gap")
	}
	writeRecoverySegment(t, archive, base, badHistoryCRC(disk), now.Add(-3*time.Minute+time.Second))
	var workers sync.WaitGroup
	start := make(chan struct{})
	for _, action := range []func() error{
		func() error { _, err := sink.ScanApplicationHistory(""); return err },
		func() error { return sink.Write(tierRecord(LevelWarn, "concurrent append")) },
		func() error { return sink.SetRetention(LogsRetention{MaxUse: 64 << 20, MaxRetention: time.Hour}) },
	} {
		workers.Go(func() {
			<-start
			for range 8 {
				if err := action(); err != nil {
					t.Errorf("concurrent history operation: %v", err)
				}
			}
		})
	}
	close(start)
	workers.Wait()
	if scan := scanGapHistory(t, sink, ""); scan.Outcome != wire.PageOutcomeGap || !scan.KnownGap {
		t.Fatalf("concurrent history did not retain the observed damage: %+v", scan)
	}
}
