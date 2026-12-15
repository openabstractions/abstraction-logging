package store

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"

	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

type tierClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *tierClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *tierClock) Add(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func tierEmitter(t *testing.T, name string) Emitter {
	t.Helper()
	resource, err := PrepareApplicationResource(filepath.Join(t.TempDir(), name+".exe"))
	if err != nil {
		t.Fatal(err)
	}
	return Emitter{Version: 1, Account: "test-account", Program: resource.Program, Key: resource.CapturedFileKey}
}

func openTiered(t *testing.T, path string, maxUse int64, p TierPolicy) (*FileSink, *tierClock) {
	t.Helper()
	clock := &tierClock{now: time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)}
	if p.Now == nil {
		p.Now = clock.Now
	}
	p.BatchInterval = time.Hour // tests flush explicitly
	if p.Report == nil {
		p.Report = func(err error) {
			var removed retainedLogRemoval
			var held retainedIndexHeld
			if !errors.As(err, &removed) && !errors.As(err, &held) {
				t.Errorf("store report: %v", err)
			}
		}
	}
	s, err := OpenTieredFileSink(path, ResolvedLogsRetention{MaxUse: &maxUse}, p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, clock
}

func tierRecord(level Level, msg string) Record {
	return Record{Schema: 1, Time: Timestamp{Time: time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)}, Level: level, Msg: msg}
}

func allRows(t *testing.T, s *FileSink) []HistoryRow {
	t.Helper()
	var rows []HistoryRow
	cursor := ""
	for {
		scan, err := s.ScanApplicationHistory(cursor)
		if err != nil || scan.Outcome != wire.PageOutcomePage {
			t.Fatalf("scan %q: %+v %v", cursor, scan.Outcome, err)
		}
		rows = append(rows, scan.Rows...)
		if scan.AtEnd {
			return rows
		}
		cursor = scan.Next
	}
}

func TestTieredKeepsInfoInMemoryAndPersistsWarnCompressed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	s, _ := openTiered(t, path, 64<<20, TierPolicy{})
	app := tierEmitter(t, "app")
	for i := 0; i < 50; i++ {
		if err := s.AdmitAttributed(tierRecord(LevelInfo, "chatty "+strconv.Itoa(i)), app); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "disk nearly full"), app); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	rows := allRows(t, s)
	if len(rows) != 1 || rows[0].Record.Msg != "disk nearly full" || rows[0].Emitter == nil || rows[0].Emitter.Program != app.Program {
		t.Fatalf("persisted rows: %+v", rows)
	}
	if ring := s.tiered.engine.ringOf(app.Program); len(ring) != 51 || ring[0].persisted || !ring[50].persisted {
		t.Fatalf("ring holds every level: %d", len(ring))
	}
	if stats := s.TierStats(); stats.Applications[app.Program].MemoryOnly != 50 || stats.Written == 0 {
		t.Fatalf("stats: %+v", stats)
	}
	// The history folder holds gzip members, and no plain active file.
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("plain active file: %v", err)
	}
	segments, _ := filepath.Glob(filepath.Join(path+".history", "*"+gzSegmentSuffix))
	if len(segments) != 1 {
		t.Fatalf("segments: %v", segments)
	}
	raw, err := os.ReadFile(segments[0])
	if err != nil {
		t.Fatal(err)
	}
	z, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := io.ReadAll(z)
	if err != nil || !bytes.Contains(plain, []byte("disk nearly full")) || bytes.Contains(plain, []byte("chatty")) {
		t.Fatalf("segment content: %q %v", plain, err)
	}
	// The person can raise an application's kept level.
	debug := LevelDebug
	s.SetKeepLevel(app.Program, &debug)
	s.AdmitAttributed(tierRecord(LevelInfo, "now kept"), app)
	s.Flush()
	if rows = allRows(t, s); len(rows) != 2 || rows[1].Record.Msg != "now kept" {
		t.Fatalf("raised keep level: %+v", rows)
	}
}

func TestTieredCollapsesRepeatsIntoCountedRecords(t *testing.T) {
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	app := tierEmitter(t, "repeater")
	for i := 0; i < 10000; i++ {
		s.AdmitAttributed(tierRecord(LevelError, fmt.Sprintf("request %d failed", i)), app)
		if i%100 == 99 {
			clock.Add(100 * time.Millisecond)
		}
	}
	s.Flush()
	clock.Add(11 * time.Second)
	s.Flush()
	rows := allRows(t, s)
	if len(rows) != 2 || rows[0].Record.Msg != "request 0 failed" || rows[0].Record.Attrs[AttrRepeatCount] != "" {
		t.Fatalf("first instance: %+v", rows)
	}
	if rows[1].Record.Attrs[AttrRepeatCount] != "9999" || rows[1].Record.Msg != "request 9999 failed" || rows[1].Record.Attrs[AttrRepeatFirst] == "" || rows[1].Record.Attrs[AttrRepeatLast] == "" {
		t.Fatalf("collapsed record: %+v", rows[1].Record)
	}
	if got := s.TierStats().Applications[app.Program].Collapsed; got != 9999 {
		t.Fatalf("collapsed count %d", got)
	}
}

func TestTieredOpenRepeatGroupWritesItsCountEachFlushPeriod(t *testing.T) {
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	app := tierEmitter(t, "steady")
	total := 0
	for minute := 0; minute < 3; minute++ {
		for i := 0; i < 60; i++ {
			s.AdmitAttributed(tierRecord(LevelWarn, "queue full"), app)
			total++
			clock.Add(time.Second)
			s.Flush()
		}
	}
	clock.Add(11 * time.Second)
	s.Flush()
	rows := allRows(t, s)
	sum := 1
	for _, row := range rows[1:] {
		n, err := strconv.Atoi(row.Record.Attrs[AttrRepeatCount])
		if err != nil {
			t.Fatalf("row without count: %+v", row.Record)
		}
		sum += n
	}
	if sum != total || len(rows) < 3 || len(rows) > 5 {
		t.Fatalf("counts sum to %d of %d over %d rows", sum, total, len(rows))
	}
}

func TestTieredRateLimitKeepsExcessInMemoryAndSaysSo(t *testing.T) {
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{Rate: 5, Burst: 10})
	app := tierEmitter(t, "flood")
	for i := 0; i < 100; i++ {
		s.AdmitAttributed(tierRecord(LevelWarn, "unique "+strings.Repeat("x", i%7)+string(rune('a'+i%26))+string(rune('a'+i/26))), app)
	}
	s.Flush()
	if rows := allRows(t, s); len(rows) != 10 {
		t.Fatalf("burst admitted %d", len(rows))
	}
	clock.Add(time.Minute)
	s.Flush()
	rows := allRows(t, s)
	notice := rows[len(rows)-1].Record
	if notice.Attrs[AttrLimitedDropped] != "90" || notice.Attrs[AttrLimitedReason] != "rate" || notice.Attrs[AttrLimitedTop+"1"] == "" {
		t.Fatalf("limited notice: %+v", notice)
	}
	if got := s.TierStats().Applications[app.Program].MemoryOnly; got != 90 {
		t.Fatalf("memory only %d", got)
	}
}

func TestTieredErrorPersistsContextBeforeIt(t *testing.T) {
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	app := tierEmitter(t, "context")
	s.AdmitAttributed(tierRecord(LevelInfo, "long ago"), app)
	clock.Add(time.Minute)
	for i := 0; i < 300; i++ {
		s.AdmitAttributed(tierRecord(LevelInfo, "step "+strconv.Itoa(i)), app)
	}
	s.AdmitAttributed(tierRecord(LevelError, "it broke"), app)
	s.Flush()
	rows := allRows(t, s)
	if len(rows) != 257 || rows[256].Record.Msg != "it broke" || rows[0].Record.Msg != "step 44" || rows[0].Record.Attrs[AttrContext] != "before_error" {
		t.Fatalf("context rows: %d %+v", len(rows), rows[0].Record)
	}
}

func TestTieredDailyBudgetBoundsBytesWritten(t *testing.T) {
	const budget = 64 << 10
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{ApplicationDailyBudget: budget, Rate: 1e9, Burst: 1e9})
	app := tierEmitter(t, "unique")
	other := tierEmitter(t, "quiet")
	s.AdmitAttributed(tierRecord(LevelWarn, "quiet app warning"), other)
	for i := 0; i < 20000; i++ {
		s.AdmitAttributed(tierRecord(LevelError, uniqueText(i)), app)
		if i%500 == 0 {
			s.Flush()
		}
	}
	s.Flush()
	stats := s.TierStats()
	written := stats.Applications[app.Program].WrittenToday
	if written > budget+4096 || stats.Applications[app.Program].MemoryOnly == 0 {
		t.Fatalf("budget: wrote %d of %d, memory only %d", written, budget, stats.Applications[app.Program].MemoryOnly)
	}
	clock.Add(time.Hour)
	s.Flush()
	rows := allRows(t, s)
	if rows[0].Record.Msg != "quiet app warning" {
		t.Fatalf("other app's record: %+v", rows[0].Record)
	}
	last := rows[len(rows)-1].Record
	if !strings.Contains(last.Attrs[AttrLimitedReason], "daily_budget") {
		t.Fatalf("budget notice: %+v", last)
	}
	// A new UTC day restores the budget.
	clock.Add(24 * time.Hour)
	before := len(allRows(t, s))
	s.AdmitAttributed(tierRecord(LevelError, "next day"), app)
	s.Flush()
	if rows = allRows(t, s); len(rows) != before+1 {
		t.Fatalf("next day not admitted: %d %d", len(rows), before)
	}
}

func uniqueText(i int) string {
	var b strings.Builder
	for n := i + 1; n > 0; n /= 26 {
		b.WriteByte(byte('a' + n%26))
	}
	return "failure " + b.String() + " in " + strings.Repeat(b.String(), 3)
}

func TestTieredQuotaRemovesOnlyTheFloodersOldestRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	s, _ := openTiered(t, path, 64<<20, TierPolicy{ApplicationQuota: 24 << 10, SegmentBytes: 16 << 10, Rate: 1e9, Burst: 1e9})
	flood := tierEmitter(t, "flood")
	quiet := tierEmitter(t, "quiet")
	for i := 0; i < 4000; i++ {
		if i%400 == 0 {
			s.AdmitAttributed(tierRecord(LevelWarn, "quiet "+uniqueText(i)), quiet)
		}
		s.AdmitAttributed(tierRecord(LevelWarn, uniqueText(i)), flood)
		if i%50 == 0 {
			s.Flush()
		}
	}
	s.Flush()
	s.mu.Lock()
	kept := s.keptLocked(flood.Program)
	s.mu.Unlock()
	if kept > 24<<10 {
		t.Fatalf("flooder keeps %d", kept)
	}
	rows := allRows(t, s)
	var quietRows, floodRows int
	firstFlood := ""
	for _, row := range rows {
		switch row.Emitter.Program {
		case quiet.Program:
			quietRows++
		case flood.Program:
			if floodRows == 0 {
				firstFlood = row.Record.Msg
			}
			floodRows++
		}
	}
	if quietRows != 10 || floodRows == 0 || firstFlood == uniqueText(0) {
		t.Fatalf("quiet %d, flood %d from %q", quietRows, floodRows, firstFlood)
	}
	// Reopening reads the same history from the indexes.
	s.Close()
	again, _ := openTiered(t, path, 64<<20, TierPolicy{ApplicationQuota: 24 << 10, SegmentBytes: 16 << 10})
	if reread := allRows(t, again); len(reread) != len(rows) {
		t.Fatalf("reopened %d of %d", len(reread), len(rows))
	}
}

func TestTieredCompactionKeepsEveryOtherRowsPosition(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{SegmentBytes: 2 << 10})
	a, b := tierEmitter(t, "a"), tierEmitter(t, "b")
	for i := 0; i < 40; i++ {
		s.AdmitAttributed(tierRecord(LevelWarn, "a "+uniqueText(i)), a)
		s.AdmitAttributed(tierRecord(LevelWarn, "b "+uniqueText(i)), b)
		s.Flush()
	}
	mid, err := s.ScanApplicationHistory("")
	if err != nil || len(mid.Rows) < 2 {
		t.Fatal(err)
	}
	// Cursors before the compaction: after a's first row, and before b's.
	afterA, beforeB := mid.Rows[0].After, mid.Rows[1].Before
	s.mu.Lock()
	if len(s.retention.segments) < 2 {
		s.mu.Unlock()
		t.Fatal("no sealed segments")
	}
	if _, err = s.compactLocked(0, a.Program); err != nil {
		s.mu.Unlock()
		t.Fatal(err)
	}
	s.mu.Unlock()
	for _, cursor := range []string{afterA, beforeB, mid.Rows[0].Before} {
		scan, _ := s.ScanApplicationHistory(cursor)
		if scan.Outcome != wire.PageOutcomePage || scan.KnownGap || len(scan.Rows) == 0 || scan.Rows[0].Record.Msg != "b "+uniqueText(0) {
			t.Fatalf("cursor %s after compaction: %+v", cursor, scan)
		}
	}
	rows := allRows(t, s)
	seen := map[string]bool{}
	for _, row := range rows {
		seen[row.Record.Msg] = true
	}
	if !seen["b "+uniqueText(0)] || seen["a "+uniqueText(0)] || !seen["a "+uniqueText(39)] {
		t.Fatal("compaction removed the wrong rows")
	}
}

func TestTieredCompactionRefusesShortSegmentReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	s, _ := openTiered(t, path, 64<<20, TierPolicy{SegmentBytes: 2 << 10})
	a, b := tierEmitter(t, "a"), tierEmitter(t, "b")
	for i := 0; i < 12; i++ {
		if err := s.AdmitAttributed(tierRecord(LevelWarn, "a "+uniqueText(i)), a); err != nil {
			t.Fatal(err)
		}
		if err := s.AdmitAttributed(tierRecord(LevelWarn, "b "+uniqueText(i)), b); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.retention.segments) == 0 {
		t.Fatal("no sealed segment")
	}
	segment := s.retention.segments[0]
	archive := filepath.Join(path+".history", segment.name)
	before, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	content, closeContent, err := s.contentLocked(segment, false)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(io.NewSectionReader(content, 0, segment.size))
	if err := errors.Join(err, closeContent()); err != nil {
		t.Fatal(err)
	}
	first := bytes.IndexByte(raw, '\n') + 1
	if first <= 0 || first >= len(raw) || rowQuotaProgram(raw[:first]) != a.Program {
		t.Fatal("need a complete matching row followed by another row")
	}
	// Simulate a positioned reader that supplies the first complete row
	// before failing to read the remainder of the declared segment.
	s.tiered.cacheSegment(segment.key, raw[:first])
	if removed, err := s.compactLocked(0, a.Program); removed || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short read was accepted: removed=%v err=%v", removed, err)
	}
	after, err := os.ReadFile(archive)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("rejected compaction changed the segment: %v", err)
	}
}

func TestTieredRetentionReportsIndexCleanupAfterRemovingSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	reports := make(chan error, 2)
	var s *FileSink
	s, _ = openTiered(t, path, 64<<20, TierPolicy{SegmentBytes: 2 << 10, Report: func(err error) {
		if !s.mu.TryLock() {
			t.Error("index cleanup report ran under the sink mutex")
		} else {
			s.mu.Unlock()
			_ = s.TierStats()
		}
		select {
		case reports <- err:
		default:
			t.Errorf("unexpected additional store report: %v", err)
		}
	}})
	app := tierEmitter(t, "app")
	for i := 0; i < 30; i++ {
		if err := s.AdmitAttributed(tierRecord(LevelWarn, uniqueText(i)), app); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	before := len(s.retention.segments)
	if before < 2 {
		t.Fatal("need two sealed segments")
	}
	segment := s.retention.segments[0]
	archive := s.retention.archive
	index := indexName(segment.base)
	if err := archive.Remove(index); err != nil {
		t.Fatal(err)
	}
	// A nonempty directory gives the optional index cleanup a real error,
	// independent of how the runner implements permission checks.
	if err := archive.Mkdir(index, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := archive.WriteFile(filepath.Join(index, "kept"), []byte("owned fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	used := s.tiered.activeDisk
	for _, current := range s.retention.segments {
		used += current.info.Size()
	}
	if err := s.SetRetention(LogsRetention{MaxUse: used - segment.info.Size()}); err != nil {
		t.Fatalf("optional index cleanup stopped retention: %v", err)
	}
	select {
	case report := <-reports:
		if !strings.Contains(report.Error(), index) {
			t.Fatalf("index cleanup error was lost: %v", report)
		}
	default:
		t.Fatal("index cleanup failure was not reported")
	}
	select {
	case report := <-reports:
		var removed retainedLogRemoval
		if !errors.As(report, &removed) || removed.name != segment.name || removed.limit != "size" {
			t.Fatalf("completed removal was not reported: %v", report)
		}
	default:
		t.Fatal("completed removal was not reported")
	}
	if _, err := archive.Lstat(segment.name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("segment was not removed: %v", err)
	}
	if len(s.retention.segments) != before-1 || s.retention.segments[0].key == segment.key {
		t.Fatal("in-memory history retained the removed segment")
	}
}

func TestTieredRepairsTornSegmentAndSealsLegacyActiveFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	legacy, err := OpenRetainedFileSink(path, LogsRetention{MaxUse: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err = legacy.Write(retentionRecord("from the plain runtime")); err != nil {
		t.Fatal(err)
	}
	legacy.Close()
	s, _ := openTiered(t, path, 64<<20, TierPolicy{})
	app := tierEmitter(t, "app")
	s.AdmitAttributed(tierRecord(LevelWarn, "whole member"), app)
	s.Flush()
	s.mu.Lock()
	active := filepath.Join(path+".history", s.tiered.activeName)
	s.mu.Unlock()
	// Simulate a crash: the process ends while a member is half written.
	s.tiered.stopOnce.Do(func() { close(s.tiered.stop); <-s.tiered.done })
	s.mu.Lock()
	s.tiered.active.Close()
	s.tiered.active, s.f = nil, nil
	s.historyClosed = true
	s.retention.close()
	s.mu.Unlock()
	member, _ := gzipMember([]byte(`{"msg":"torn"}` + "\n"))
	f, err := os.OpenFile(active, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(member[:len(member)/2]); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	again, _ := openTiered(t, path, 64<<20, TierPolicy{})
	rows := allRows(t, again)
	if len(rows) != 2 || rows[0].Record.Msg != "from the plain runtime" || rows[1].Record.Msg != "whole member" {
		t.Fatalf("repaired history: %+v", rows)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("legacy active file left: %v", err)
	}
}

// Two popups a second apart, at a keep level that persists INFO, stay two
// rows with their own fields.
func TestTieredKeepsEachPopupRow(t *testing.T) {
	info := LevelInfo
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{KeepLevel: &info})
	runtime := tierEmitter(t, "runtime")
	for _, id := range []string{"q1", "q2"} {
		r := tierRecord(LevelInfo, "asks.popup.shown")
		r.Attrs = map[string]string{"question.id": id, "popup.heading": "Allow " + id}
		if err := s.AdmitAttributed(r, runtime); err != nil {
			t.Fatal(err)
		}
		clock.Add(time.Second)
	}
	s.Flush()
	clock.Add(11 * time.Second)
	s.Flush()
	var ids []string
	for _, row := range allRows(t, s) {
		if row.Record.Attrs[AttrRepeatCount] != "" {
			t.Fatalf("a popup row was merged: %+v", row.Record)
		}
		ids = append(ids, row.Record.Attrs["question.id"])
	}
	if len(ids) != 2 || ids[0] != "q1" || ids[1] != "q2" {
		t.Fatalf("popup rows %v", ids)
	}
}
