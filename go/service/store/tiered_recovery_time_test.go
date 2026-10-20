package store

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func savedRecoveryRow(t *testing.T, at time.Time, message string) []byte {
	t.Helper()
	stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return at }}}
	return stamp.stampLocked(recoveryRow(t, message))
}

func TestRecoveredTailUsesRowTimeForAge(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	savedAt := time.Now().UTC().Truncate(time.Second).Add(-48 * time.Hour)
	age := time.Hour
	clock := &tierClock{now: savedAt.Add(age - time.Second)}
	kept := recoveryMember(t, savedRecoveryRow(t, savedAt, "retained row"))
	torn := recoveryMember(t, savedRecoveryRow(t, savedAt.Add(time.Second), "unfinished row"))
	file := writeRecoverySegment(t, archive, 0, slices.Concat(kept, torn[:len(torn)-4]), savedAt)
	index := filepath.Join(archive, indexName(0))
	open := func() *FileSink {
		t.Helper()
		s, err := OpenTieredFileSink(path, ResolvedLogsRetention{MaxRetention: &age}, TierPolicy{
			Now: clock.Now, BatchInterval: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	for attempt := range 4 {
		s := open()
		if info, err := os.Stat(file); err != nil || info.Size() != int64(len(kept)) || !info.ModTime().After(savedAt.Add(age)) {
			t.Fatalf("start %d: recovery did not keep the repaired file with its native time: %v, %v", attempt, info, err)
		}
		if _, err := os.Stat(index); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("start %d: recovery left a saved index: %v", attempt, err)
		}
		if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "retained row" {
			t.Fatalf("start %d: confirmed rows %+v", attempt, rows)
		}
		if attempt == 3 {
			clock.Add(time.Second)
			if err := s.Collect(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the row's age crossed the limit without collection: %v", err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetainedHistoryReadOnlyAfterLock(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	first := recoveryRow(t, "completed before archive preparation failed")
	disk := recoveryMember(t, first)
	healthy := writeRecoverySegment(t, archive, 0, disk, at)
	tail := slices.Concat(disk, disk[:len(disk)-4])
	torn := writeRecoverySegment(t, archive, int64(len(first)), tail, at)
	stale := filepath.Join(archive, indexName(0)+tmpSuffix)
	staleBytes := []byte("unfinished sidecar")
	if err := os.WriteFile(stale, staleBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	var reports []error
	policy := TierPolicy{Now: func() time.Time { return at }, BatchInterval: time.Hour, Report: func(err error) { reports = append(reports, err) }}
	zero := int64(0)
	s, err := openRetained(path, ResolvedLogsRetention{MaxUse: &zero}, &policy, func(archive *os.Root) (bool, error) {
		contender, err := archive.OpenFile("writer.lock", os.O_RDWR, 0)
		if err != nil {
			return false, err
		}
		defer contender.Close()
		if err := lockRetainedHistory(contender); !errors.Is(err, ErrRetentionOwner) {
			return false, errors.Join(errors.New("archive preparation ran without the writer lock"), err)
		}
		// Model a directory that still admits reads but cannot be tightened.
		return true, os.ErrPermission
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	firstPage := scanGapHistory(t, s, "")
	if !firstPage.KnownGap || firstPage.AtEnd || len(firstPage.Rows) != 1 ||
		firstPage.Rows[0].Record.Msg != "completed before archive preparation failed" {
		t.Fatalf("archive maintenance refusal hid healthy saved history: %+v", firstPage)
	}
	if err := s.Collect(); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("collection did not report refused archive preparation: %v", err)
	}
	if err := s.Write(tierRecord(LevelWarn, "refused while archive maintenance is blocked")); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("append escaped the blocked archive: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if len(reports) < 2 || !slices.ContainsFunc(reports, func(err error) bool { return errors.Is(err, os.ErrPermission) }) {
		t.Fatalf("the host did not report refused archive preparation: %v", reports)
	}
	for name, want := range map[string][]byte{healthy: disk, torn: tail, stale: staleBytes} {
		got, err := os.ReadFile(name)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("refused maintenance changed %s: %v", filepath.Base(name), err)
		}
	}
	if _, err := os.Lstat(filepath.Join(archive, indexName(0))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused maintenance saved a replacement index: %v", err)
	}
}

func TestRetainedHistoryRetriesArchivePreparation(t *testing.T) {
	path := gapHistoryPath(t)
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	old := recoveryRow(t, "saved before archive refusal")
	saved := writeRecoverySegment(t, path+".history", 0, recoveryMember(t, old), at)
	var reports []error
	policy := TierPolicy{Now: func() time.Time { return at }, BatchInterval: time.Hour, Report: func(err error) { reports = append(reports, err) }}
	var ready bool
	var checks int
	s, err := openRetained(path, ResolvedLogsRetention{}, &policy, func(*os.Root) (bool, error) {
		checks++
		if !ready {
			return true, os.ErrPermission
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first := scanGapHistory(t, s, "")
	if checks != 1 || first.KnownGap || !first.AtEnd || len(first.Rows) != 1 {
		t.Fatalf("startup did not preserve the checked archive: checks=%d %+v", checks, first)
	}
	if err := s.Write(tierRecord(LevelWarn, "refused while protection is pending")); !errors.Is(err, os.ErrPermission) || checks != 2 {
		t.Fatalf("a refused write did not recheck protection: checks=%d %v", checks, err)
	}
	ready = true
	if err := s.Collect(); err != nil || checks != 3 {
		t.Fatalf("collection did not retry cleared archive preparation: checks=%d %v", checks, err)
	}
	if err := s.Write(tierRecord(LevelWarn, "saved after protection recovered")); err != nil {
		t.Fatal(err)
	}
	next := scanGapHistory(t, s, first.Next)
	if !next.AtEnd || len(next.Rows) != 1 || next.Rows[0].Before != first.Next || next.Rows[0].Record.Msg != "saved after protection recovered" {
		t.Fatalf("retry advanced or replaced an admitted position: %+v", next)
	}
	if len(reports) != 3 || !errors.Is(reports[0], os.ErrPermission) ||
		!strings.Contains(reports[1].Error(), "archive protection restored") ||
		!strings.Contains(reports[2].Error(), "saving resumed, rows not saved: 1") {
		t.Fatalf("archive retry did not report the failed cause and recovery once: %v", reports)
	}
	if _, err := os.Stat(saved); err != nil {
		t.Fatalf("archive retry discarded its already admitted segment: %v", err)
	}
}

func TestRetainedHistoryDefersStartupCutAfterArchiveProtectionReturns(t *testing.T) {
	path := gapHistoryPath(t)
	at := time.Now().UTC().Truncate(time.Second).Add(-48 * time.Hour)
	kept := recoveryMember(t, savedRecoveryRow(t, at, "row before a deferred cut"))
	last := recoveryMember(t, recoveryRow(t, "unfinished member"))
	contents := slices.Concat(kept, last[:len(last)-4])
	torn := writeRecoverySegment(t, path+".history", 0, contents, at)
	policy := TierPolicy{Now: func() time.Time { return at.Add(time.Hour) }, BatchInterval: time.Hour}
	ready := false
	s, err := openRetained(path, ResolvedLogsRetention{}, &policy, func(*os.Root) (bool, error) {
		if !ready {
			return true, os.ErrPermission
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	ready = true
	if err := s.Write(tierRecord(LevelWarn, "cannot overtake the deferred cut")); !errors.Is(err, errHistoryStartupRepairPending) {
		t.Fatalf("archive protection recovery overran the deferred source: %v", err)
	}
	if scan := scanGapHistory(t, s, ""); scan.Outcome != wire.PageOutcomeGap || !scan.KnownGap || len(scan.Rows) != 0 {
		t.Fatalf("archive protection recovery changed the admitted roster: %+v", scan)
	}
	if got, err := os.ReadFile(torn); err != nil || !bytes.Equal(got, contents) {
		t.Fatalf("an in-process retry cut the startup source: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := openTiered(t, path, 1<<20, policy)
	if rows := allRows(t, reopened); len(rows) != 1 || rows[0].Record.Msg != "row before a deferred cut" {
		t.Fatalf("a fresh open did not recover the deferred row: %+v", rows)
	}
	if got, err := os.ReadFile(torn); err != nil || !bytes.Equal(got, kept) {
		t.Fatalf("fresh startup did not cut its verified tail: %v", err)
	}
}

func TestUnindexedSegmentTimeBounds(t *testing.T) {
	for _, entry := range []struct {
		name   string
		delta  time.Duration
		legacy bool
		held   bool
	}{
		{name: "two_seconds_early", delta: -2 * time.Second},
		{name: "three_seconds_early", delta: -3 * time.Second, held: true},
		{name: "one_minute_late", delta: time.Minute},
		{name: "sixty_one_seconds_late", delta: 61 * time.Second, held: true},
		{name: "legacy_row_has_no_sink_time", delta: time.Hour, legacy: true},
	} {
		t.Run(entry.name, func(t *testing.T) {
			path := gapHistoryPath(t)
			archive := path + ".history"
			at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			row := savedRecoveryRow(t, at, "row with an independent record time")
			if entry.legacy {
				row = recoveryRow(t, "legacy row")
			}
			writeRecoverySegment(t, archive, 0, recoveryMember(t, row), at.Add(entry.delta))
			var holds []retainedIndexHeld
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return at.Add(time.Hour) }, Report: func(err error) {
				var held retainedIndexHeld
				if errors.As(err, &held) {
					holds = append(holds, held)
				} else {
					t.Error(err)
				}
			}})
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			_, err := os.Stat(filepath.Join(archive, indexName(0)))
			if entry.held && (!errors.Is(err, os.ErrNotExist) || len(holds) != 1) ||
				!entry.held && (err != nil || len(holds) != 0) {
				t.Fatalf("native time delta %s: index=%v, reports=%v", entry.delta, err, holds)
			}
		})
	}
}

func TestRecoveredTailHoldsIndexAcrossRestart(t *testing.T) {
	for _, kind := range []string{"wrong file", "directory"} {
		t.Run(kind, func(t *testing.T) {
			path := gapHistoryPath(t)
			archive := path + ".history"
			at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			now := at.Add(2 * time.Hour)
			writeRecoverySegment(t, archive, 0, recoveryMember(t, savedRecoveryRow(t, at, "saved row")), now)
			index := filepath.Join(archive, indexName(0))
			switch kind {
			case "wrong file":
				if err := os.WriteFile(index, []byte("old invalid index"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "directory":
				if err := os.Mkdir(index, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return now }, Report: func(error) {}})
				if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "saved row" {
					t.Fatalf("index state hid the readable row: %+v", rows)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				info, err := os.Lstat(index)
				if kind == "wrong file" && !errors.Is(err, os.ErrNotExist) ||
					kind == "directory" && (err != nil || !info.IsDir()) {
					t.Fatalf("held index was saved or the refused artifact changed: %v, %v", info, err)
				}
			}
		})
	}
}

func TestRecoveredTailKeepsAccountingDay(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	midnight := time.Date(2026, 11, 23, 0, 0, 0, 0, time.UTC)
	savedAt := midnight.Add(-time.Second)
	app := tierEmitter(t, "recover-budget")
	row, err := encodeAttributed(recoveryRow(t, "saved before midnight"), app, 65536)
	if err != nil {
		t.Fatal(err)
	}
	stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return savedAt }}}
	kept := recoveryMember(t, stamp.stampLocked(row))
	torn := recoveryMember(t, recoveryRow(t, "unfinished member"))
	writeRecoverySegment(t, archive, 0, slices.Concat(kept, torn[:len(torn)-4]), savedAt)
	for _, now := range []time.Time{savedAt, savedAt, midnight, midnight.Add(time.Second)} {
		s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return now }})
		want := int64(0)
		if now.Before(midnight) {
			want = int64(len(kept))
		}
		appBytes := s.TierStats().Applications[app.Program].WrittenToday
		s.tiered.engine.mu.Lock()
		total := s.tiered.engine.written
		s.tiered.engine.mu.Unlock()
		if appBytes != want || total != want {
			t.Fatalf("accounting at %s: app=%d total=%d want=%d", now, appBytes, total, want)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRecoveredTailClockChanges(t *testing.T) {
	for _, entry := range []struct {
		name  string
		delta time.Duration
	}{{name: "behind", delta: -4 * time.Hour}, {name: "ahead", delta: 4 * time.Hour}} {
		t.Run(entry.name, func(t *testing.T) {
			path := gapHistoryPath(t)
			at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			clock := &tierClock{now: at.Add(-3 * time.Hour)}
			row := savedRecoveryRow(t, at, "hold through a clock correction")
			file := writeRecoverySegment(t, path+".history", 0, recoveryMember(t, row), at.Add(entry.delta))
			age := 2 * time.Hour
			s, err := OpenTieredFileSink(path, ResolvedLogsRetention{MaxRetention: &age}, TierPolicy{Now: clock.Now, BatchInterval: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			if rows := allRows(t, s); len(rows) != 1 {
				t.Fatalf("future row time interfered with the current clock: %+v", rows)
			}
			clock.Add(4 * time.Hour) // The clock now makes the saved row time usable.
			if err := s.Collect(); err != nil {
				t.Fatal(err)
			}
			if rows := allRows(t, s); len(rows) != 1 {
				t.Fatalf("correcting the clock expired a young saved row: %+v", rows)
			}
			clock.Add(time.Hour)
			if err := s.Collect(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(file); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the age limit did not take effect after the correction: %v", err)
			}
		})
	}
}

func TestRecoveredTailSeekKeepsRows(t *testing.T) {
	for _, delta := range []time.Duration{-4 * time.Hour, 4 * time.Hour} {
		t.Run(delta.String(), func(t *testing.T) {
			path := gapHistoryPath(t)
			at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			first := savedRecoveryRow(t, at, "first saved row")
			second := savedRecoveryRow(t, at.Add(time.Hour), "later saved row")
			writeRecoverySegment(t, path+".history", 0, recoveryMember(t, slices.Concat(first, second)), at.Add(delta))
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return at.Add(5 * time.Hour) }})
			for _, since := range []time.Time{at.Add(-time.Minute), at, at.Add(time.Minute)} {
				pos, outcome := s.SeekApplicationHistory(since)
				if outcome != wire.PageOutcomePage {
					t.Fatalf("seek with adjusted time %s: %v", since, outcome)
				}
				suffix := scanGapHistory(t, s, pos)
				if suffix.Outcome != wire.PageOutcomePage || len(suffix.Rows) == 0 || suffix.Rows[len(suffix.Rows)-1].Record.Msg != "later saved row" {
					t.Fatalf("seek skipped held-back content: %+v", suffix)
				}
				if !since.After(at) && suffix.Rows[0].Record.Msg != "first saved row" {
					t.Fatalf("seek skipped the first row in its window: %+v", suffix)
				}
			}
		})
	}
}

func TestHeldIndexCompaction(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Now().UTC().Truncate(time.Second).Add(-48 * time.Hour)
	kept := savedRecoveryRow(t, at, "retained after compaction")
	app := tierEmitter(t, "compacted-app")
	maybeRemoved, err := encodeAttributed(recoveryRow(t, "compacted row"), app, 65536)
	if err != nil {
		t.Fatal(err)
	}
	later := at.Add(time.Hour)
	stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return later }}}
	removed := stamp.stampLocked(maybeRemoved)
	writeRecoverySegment(t, archive, 0, recoveryMember(t, slices.Concat(kept, removed)), later.Add(4*time.Hour))
	policy := TierPolicy{Now: func() time.Time { return later.Add(4 * time.Hour) }}
	s, _ := openTiered(t, path, 1<<20, policy)
	s.mu.Lock()
	_, err = s.compactLocked(0, app.Program)
	segment := s.retention.segments[0]
	s.unlockTieredDiagnostics()
	if err != nil || !segment.indexHeld || !segment.newestRow.Equal(at) || segment.size != int64(len(kept)+len(removed)) {
		t.Fatalf("compaction did not keep the remaining row's time and positions: %+v, %v", segment, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := openTiered(t, path, 1<<20, policy)
	if rows := allRows(t, reopened); len(rows) != 1 || rows[0].Record.Msg != "retained after compaction" {
		t.Fatalf("reopen after held compaction: %+v", rows)
	}
	if _, err := os.Lstat(filepath.Join(archive, indexName(0))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compaction or reopening saved a held-back index: %v", err)
	}
}

func TestHeldIndexesHaveBoundedDecode(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	physical := at.Add(3 * time.Hour)
	var base int64
	var bases []int64
	for _, text := range []string{"first held segment", "second held segment"} {
		bases = append(bases, base)
		row := savedRecoveryRow(t, at, text)
		writeRecoverySegment(t, archive, base, recoveryMember(t, row), physical)
		base += int64(len(row))
	}
	const segmentBytes int64 = 4096
	oversized := recoveryMember(t, bytes.Repeat([]byte{'x'}, int(2*segmentBytes)+MaxHistoryScanBytes+1))
	third := writeRecoverySegment(t, archive, base, oversized, physical)
	for range 3 {
		s, _ := openTiered(t, path, 1<<20, TierPolicy{SegmentBytes: segmentBytes, Now: func() time.Time { return physical }, Report: func(error) {}})
		s.mu.Lock()
		segments := s.retention.segments
		held := len(segments) == 3 && segments[0].indexHeld && segments[1].indexHeld &&
			segments[2].blocked && segments[2].size == s.tiered.gzipReadLimit()
		s.mu.Unlock()
		page := scanGapHistory(t, s, "")
		if !held || page.Outcome != wire.PageOutcomePage || !page.KnownGap || page.AtEnd || len(page.Rows) != 2 {
			t.Fatalf("bounded decoding lost held rows or admitted the oversized segment: %+v", page)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		for _, base := range bases {
			if _, err := os.Stat(filepath.Join(archive, indexName(base))); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("held-back index was persisted: %v", err)
			}
		}
		if got, err := os.ReadFile(third); err != nil || !bytes.Equal(got, oversized) {
			t.Fatalf("bounded decoding changed the oversized segment: %v", err)
		}
	}
}

func TestSealAfterConfirmedCutHoldsIndex(t *testing.T) {
	for _, saveAgain := range []bool{false, true} {
		name := "seal_after_cut"
		if saveAgain {
			name = "seal_after_another_saved_member"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			at := time.Now().UTC().Truncate(time.Second).Add(-48 * time.Hour)
			clock := func() time.Time { return at }
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: clock, Report: func(error) {}})
			if err := s.Write(tierRecord(LevelWarn, "first retained member")); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			s.tiered.active = &failingTierWriter{File: s.f, partial: true}
			s.mu.Unlock()
			if err := s.Write(tierRecord(LevelWarn, "cut member")); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("fixture did not cut its failed member: %v", err)
			}
			wantRows := 1
			if saveAgain {
				if err := s.Write(tierRecord(LevelWarn, "next retained member")); err != nil {
					t.Fatal(err)
				}
				wantRows++
			}
			s.mu.Lock()
			err := s.sealActiveLocked()
			s.unlockTieredDiagnostics()
			if err != nil {
				t.Fatal(err)
			}
			_, err = os.Stat(filepath.Join(path+".history", indexName(0)))
			if saveAgain && err != nil || !saveAgain && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("seal used the wrong index disposition: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, _ := openTiered(t, path, 1<<20, TierPolicy{Now: clock})
			if got := len(allRows(t, reopened)); got != wantRows {
				t.Fatalf("reopen kept %d rows, want %d", got, wantRows)
			}
			if _, err := os.Stat(filepath.Join(path+".history", indexName(0))); !saveAgain && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("reopening a file with a late cut saved its held index: %v", err)
			}
		})
	}
}
