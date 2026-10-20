package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func recoveryMember(t *testing.T, plain []byte) []byte {
	t.Helper()
	member, err := gzipMember(plain)
	if err != nil {
		t.Fatal(err)
	}
	return member
}

func recoveryRow(t *testing.T, message string) []byte {
	t.Helper()
	row, err := tierRecord(LevelWarn, message).Encode()
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func writeRecoverySegment(t *testing.T, archive string, base int64, disk []byte, at time.Time) string {
	t.Helper()
	path := filepath.Join(archive, fmt.Sprintf("%020d%s", base, gzSegmentSuffix))
	if err := os.WriteFile(path, disk, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTieredRecoveryPreservesUnprovedBytesAndExposesGap(t *testing.T) {
	before := recoveryRow(t, "before damaged segment")
	after := recoveryRow(t, "after damaged segment")
	whole := recoveryMember(t, recoveryRow(t, "whole member in damaged segment"))
	badCRC := bytes.Clone(whole)
	badCRC[len(badCRC)-8] ^= 0x80
	const segmentBytes int64 = 4096
	overRaw := int(2*segmentBytes) + MaxHistoryScanBytes + 1
	overLimit := recoveryMember(t, bytes.Repeat([]byte("x"), overRaw))

	for _, tc := range []struct {
		name  string
		disk  []byte
		index string
		raw   int
	}{
		{name: "first_bad_header", disk: []byte("not a gzip member")},
		{name: "short_bad_header", disk: []byte("oops")},
		{name: "first_bad_checksum", disk: badCRC},
		{name: "later_bad_checksum", disk: slices.Concat(whole, badCRC)},
		{name: "indexed_bad_checksum", disk: badCRC, index: "matching"},
		{name: "first_over_limit", disk: overLimit},
		{name: "later_over_limit", disk: slices.Concat(whole, overLimit)},
		{name: "indexed_over_limit", disk: overLimit, index: "matching", raw: overRaw},
		{name: "sealed_short_member", disk: slices.Concat(whole, whole[:len(whole)-4]), index: "stale"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			path := filepath.Join(t.TempDir(), "records")
			archive := path + ".history"
			if err := os.Mkdir(archive, 0o700); err != nil {
				t.Fatal(err)
			}
			badBase := int64(len(before))
			writeRecoverySegment(t, archive, 0, recoveryMember(t, before), now.Add(-2*time.Hour))
			badPath := writeRecoverySegment(t, archive, badBase, tc.disk, now.Add(-48*time.Hour))
			nextOffset := int64(2 * MaxHistoryScanBytes)
			if tc.raw > MaxHistoryScanBytes {
				// An oversized index cannot claim the proven successor's position.
				nextOffset = 256
			}
			writeRecoverySegment(t, archive, badBase+nextOffset, recoveryMember(t, after), now)
			held, err := os.Open(badPath)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			index := filepath.Join(archive, indexName(badBase))
			indexDisk := len(tc.disk)
			if tc.index == "stale" {
				indexDisk += 4
			}
			indexRaw := tc.raw
			if indexRaw == 0 {
				indexRaw = len(recoveryRow(t, "whole member in damaged segment"))
			}
			indexBytes := []byte(fmt.Sprintf(`{"v":1,"raw":%d,"disk":%d,"day":"2026-11-21"}`, indexRaw, indexDisk))
			switch tc.index {
			case "stale", "matching":
				if err := os.WriteFile(index, indexBytes, 0o600); err != nil {
					t.Fatal(err)
				}
			}

			for range 2 {
				var warnings []error
				var maxUse int64 = 64 << 20
				s, err := OpenTieredFileSink(path, ResolvedLogsRetention{MaxUse: &maxUse}, TierPolicy{
					Now: func() time.Time { return now }, SegmentBytes: segmentBytes, BatchInterval: time.Hour,
					Report: func(err error) { warnings = append(warnings, err) },
				})
				if err != nil {
					t.Fatalf("unreadable segment prevented opening intact history: %v", err)
				}
				t.Cleanup(func() { s.Close() })
				if got, err := os.ReadFile(badPath); err != nil || !bytes.Equal(got, tc.disk) {
					t.Fatalf("unproved gzip bytes changed: got %d bytes, want %d, error %v", len(got), len(tc.disk), err)
				}
				got := make([]byte, len(tc.disk))
				if _, err := held.ReadAt(got, 0); err != nil || !bytes.Equal(got, tc.disk) {
					t.Fatalf("previously opened reader lost original bytes: %v", err)
				}
				page, err := s.Read("", 256, 65536)
				if err != nil || page.Outcome != wire.PageOutcomePage || len(page.Records) != 1 || page.Records[0].Msg != "before damaged segment" || page.AtEnd {
					t.Fatalf("history before gap: %+v, %v", page, err)
				}
				for range 2 {
					gap, err := s.Read(page.Next, 256, 65536)
					if err != nil || gap.Outcome != wire.PageOutcomeGap || len(gap.Records) != 0 || gap.Next != page.Next || gap.AtEnd {
						t.Fatalf("blocked history position: %+v, %v", gap, err)
					}
				}
				seek, outcome := s.SeekApplicationHistory(now)
				if tc.index == "matching" && int64(indexRaw) < nextOffset {
					// A bounded matching index fixes the damaged segment's end.
					// Seek reports the remaining physical hole before the successor.
					if outcome != wire.PageOutcomeGap || seek != s.historyPosition(badBase+int64(indexRaw)) {
						t.Fatalf("seek did not position the hole after the indexed segment: %q, %v", seek, outcome)
					}
					gap := scanGapHistory(t, s, seek)
					requireGapHistory(t, gap, s.historyPosition(badBase+nextOffset))
					seek = gap.SkipTo
				} else if outcome != wire.PageOutcomePage {
					t.Fatalf("seek intact history after gap: %v", outcome)
				}
				page, err = s.Read(seek, 256, 65536)
				if err != nil || page.Outcome != wire.PageOutcomePage || len(page.Records) != 1 || page.Records[0].Msg != "after damaged segment" {
					t.Fatalf("intact history after gap: %+v, %v", page, err)
				}
				if err := s.Collect(); err != nil {
					t.Fatal(err)
				}
				if got, err := os.ReadFile(badPath); err != nil || !bytes.Equal(got, tc.disk) {
					t.Fatalf("collection altered unproved bytes inside the limits: %v", err)
				}
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				if len(warnings) != 1 || !strings.Contains(warnings[0].Error(), filepath.Base(badPath)) {
					t.Fatalf("wanted one report for the affected segment: %v", warnings)
				}
				switch tc.index {
				case "stale", "matching":
					got, err := os.ReadFile(index)
					if err != nil || !bytes.Equal(got, indexBytes) {
						t.Fatalf("sealed index changed: %q, %v", got, err)
					}
				default:
					if _, err := os.Lstat(index); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("an unproved segment gained an index: %v", err)
					}
				}
			}
		})
	}
}

func TestDamagedLogLimitsApplyToOversizedOldestSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	badRaw := bytes.Repeat([]byte("x"), MaxHistoryScanBytes+2*4096+1)
	random := rand.New(rand.NewPCG(1234, 5678))
	for i := range badRaw[:4096] {
		badRaw[i] = byte(random.Uint32())
	}
	bad := recoveryMember(t, badRaw)
	badPath := writeRecoverySegment(t, archive, 0, bad, now)
	goodDisk := recoveryMember(t, recoveryRow(t, "healthy history remains available"))
	goodPath := writeRecoverySegment(t, archive, int64(len(badRaw)), goodDisk, now)
	index := []byte(fmt.Sprintf(`{"v":1,"raw":%d,"disk":%d,"day":"2026-11-23"}`, len(badRaw), len(bad)))
	if err := os.WriteFile(filepath.Join(archive, indexName(0)), index, 0o600); err != nil {
		t.Fatal(err)
	}
	maxUse := int64(len(goodDisk) + 2048)
	if maxUse >= int64(len(bad)) {
		t.Fatal("damaged fixture does not put the store above the byte limit")
	}
	var reports []error
	s, _ := openTiered(t, path, 1<<20, TierPolicy{SegmentBytes: 4096, Report: func(err error) { reports = append(reports, err) }})
	for name, want := range map[string][]byte{goodPath: goodDisk, badPath: bad} {
		if got, err := os.ReadFile(name); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("damage alone changed %s: %v", filepath.Base(name), err)
		}
	}
	collectErr := s.SetResolvedRetention(ResolvedLogsRetention{MaxUse: &maxUse})
	app := tierEmitter(t, "limited-app")
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "after retention from the app queue"), app); err != nil {
		t.Fatal(err)
	}
	flushErr := s.Flush()
	directErr := s.Write(tierRecord(LevelWarn, "after retention from the runtime"))
	if runtime.GOOS == "windows" {
		if err := errors.Join(collectErr, flushErr, directErr); err != nil {
			t.Fatalf("could not save after oldest damaged file became due: %v", err)
		}
		if _, err := os.Lstat(badPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("oldest damaged file was kept: %v", err)
		}
		rows := allRows(t, s)
		if len(rows) != 3 || rows[0].Record.Msg != "healthy history remains available" ||
			rows[1].Record.Msg != "after retention from the app queue" || rows[2].Record.Msg != "after retention from the runtime" {
			t.Fatalf("healthy and saved rows after dropping the oldest file: %+v", rows)
		}
	} else {
		if !errors.Is(collectErr, errDamagedLogRemovalUnsupported) || !errors.Is(flushErr, ErrRetentionRecord) ||
			!errors.Is(directErr, ErrRetentionRecord) {
			t.Fatalf("held platform accepted an over-limit write: %v, %v, %v", collectErr, flushErr, directErr)
		}
		if got, err := os.ReadFile(badPath); err != nil || !bytes.Equal(got, bad) {
			t.Fatalf("held platform changed damaged history: %d bytes, %v", len(got), err)
		}
		if len(reports) < 2 {
			t.Fatalf("held platform did not report blocked removal: %v", reports)
		}
	}
	if got, err := os.ReadFile(goodPath); err != nil || !bytes.Equal(got, goodDisk) {
		t.Fatalf("retention changed newer healthy bytes: %d bytes, %v", len(got), err)
	}
}

func TestTieredRecoveryKeepsTerminalGapAndAdmitsHealthyNewTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	var warnings []error
	broken := []byte("not a gzip member")
	badPath := writeRecoverySegment(t, archive, 0, broken, time.Date(2026, 11, 20, 1, 0, 0, 0, time.UTC))
	policy := TierPolicy{Report: func(err error) {
		var held retainedIndexHeld
		if !errors.As(err, &held) {
			warnings = append(warnings, err)
		}
	}}
	s, _ := openTiered(t, path, 64<<20, policy)
	if page, err := s.Read("", 256, 65536); err != nil || page.Outcome != wire.PageOutcomeGap || page.Next != "" {
		t.Fatalf("terminal gap: %+v, %v", page, err)
	}
	end, err := s.Read(EndCursor, 256, 65536)
	if err != nil || end.Outcome != wire.PageOutcomePage || !end.AtEnd {
		t.Fatalf("tail position: %+v, %v", end, err)
	}
	if err := s.Write(tierRecord(LevelWarn, "fresh after terminal gap")); err != nil {
		t.Fatal(err)
	}
	if page, err := s.Read(end.Next, 256, 65536); err != nil || len(page.Records) != 1 || page.Records[0].Msg != "fresh after terminal gap" {
		t.Fatalf("reading fresh tail: %+v, %v", page, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	again, clock := openTiered(t, path, 64<<20, policy)
	seek, outcome := again.SeekApplicationHistory(clock.Now())
	if outcome != wire.PageOutcomePage {
		t.Fatalf("reopened seek: %v", outcome)
	}
	if page, err := again.Read(seek, 256, 65536); err != nil || len(page.Records) != 1 || page.Records[0].Msg != "fresh after terminal gap" {
		t.Fatalf("reopened tail: %+v, %v", page, err)
	}
	if got, err := os.ReadFile(badPath); err != nil || !bytes.Equal(got, broken) || len(warnings) != 2 {
		t.Fatalf("terminal bytes or warnings: %q, %v, %v", got, warnings, err)
	}
}

func TestTieredRecoveryReportsRealReadFailure(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	f, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// An open directory handle gives a real read failure on all supported platforms.
	if _, _, err := readGzipMembers(f, MaxHistoryScanBytes); err == nil {
		t.Fatal("an unreadable source was treated as successful EOF")
	}
}

func TestTieredRecoveryDistinguishesReadErrorsFromTornEOF(t *testing.T) {
	complete := recoveryMember(t, recoveryRow(t, "one verified member"))
	torn := recoveryMember(t, recoveryRow(t, "one interrupted member"))
	for _, tc := range []struct {
		name   string
		prefix []byte
		err    error
	}{
		{name: "first read", err: errors.New("fixture read failure")},
		{name: "later header", prefix: slices.Concat(complete, torn[:5]), err: errors.New("fixture header failure")},
		{name: "later body", prefix: slices.Concat(complete, torn[:len(torn)-4]), err: errors.New("fixture body failure")},
		{name: "later reported unexpected EOF", prefix: slices.Concat(complete, torn[:len(torn)-4]), err: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := io.MultiReader(bytes.NewReader(tc.prefix), errReader{tc.err})
			if _, _, err := readGzipMembers(input, MaxHistoryScanBytes); !errors.Is(err, tc.err) {
				t.Fatalf("read failure became a repair boundary: got %v, want %v", err, tc.err)
			}
		})
	}
}

func TestTieredRecoveryRefusesDifferentFileBeforeDecoding(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	disk := recoveryMember(t, recoveryRow(t, "a complete saved member"))
	priorPath := writeRecoverySegment(t, dir, 0, disk, at)
	currentPath := writeRecoverySegment(t, dir, 8192, disk, at)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	prior, priorKey, err := savedLogIdentity(root, filepath.Base(priorPath))
	if err != nil {
		t.Fatal(err)
	}
	currentName := filepath.Base(currentPath)
	current, currentKey, err := savedLogIdentity(root, currentName)
	if err != nil {
		t.Fatal(err)
	}
	if priorKey == "" || priorKey == currentKey || !sameGzipVersion(prior, current) {
		t.Fatal("fixture requires different files with matching size and write time")
	}
	s := &FileSink{retention: &fileRetention{archive: root}, tiered: &tieredStore{policy: TierPolicy{SegmentBytes: 4096}}}
	observed := historySegment{name: currentName, info: prior, key: priorKey, gz: true}
	plain, whole, proof, err := s.readMembersLocked(observed)
	if !errors.Is(err, errRetainedHistoryChanged) || len(plain) != 0 || whole != 0 || proof.segment.key != "" {
		t.Fatalf("the different file supplied decoded rows or recovery evidence: decoded=%d boundary=%d err=%v", len(plain), whole, err)
	}
	for _, path := range []string{priorPath, currentPath} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, disk) {
			t.Fatalf("the rejected decode changed a fixture file: %v", err)
		}
	}
}

func TestTieredRecoveryKeepsATailWithAnotherLink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	complete := recoveryMember(t, recoveryRow(t, "a complete member"))
	last := recoveryMember(t, recoveryRow(t, "a torn final member"))
	disk := slices.Concat(complete, last[:len(last)-4])
	segment := writeRecoverySegment(t, archive, 0, disk, now)
	secondName := filepath.Join(dir, "second-name")
	if err := os.Link(segment, secondName); err != nil {
		t.Fatal(err)
	}
	var reports []error
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(err error) { reports = append(reports, err) }})
	s.mu.Lock()
	blocked := len(s.retention.segments) == 1 && s.retention.segments[0].blocked
	s.mu.Unlock()
	if !blocked || len(reports) != 1 || !errors.Is(reports[0], errRetainedHistoryChanged) {
		t.Fatalf("recovery did not defer the multiple-link segment: %v, %v", blocked, reports)
	}
	for _, name := range []string{segment, secondName} {
		if got, err := os.ReadFile(name); err != nil || !bytes.Equal(got, disk) {
			t.Fatalf("deferred recovery changed the retained bytes: %v", err)
		}
	}
}

func TestTieredRecoveryRefusesChangedRepairSource(t *testing.T) {
	const name = "00000000000000000000.jsonl.gz"
	complete := recoveryMember(t, recoveryRow(t, "the complete member"))
	member := recoveryMember(t, recoveryRow(t, "the interrupted member"))
	disk := slices.Concat(complete, member[:len(member)-4])
	for _, change := range []string{"same file grew", "same size replacement", "same size rewrite", "sealed after proof"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			if err := root.WriteFile(name, disk, 0o600); err != nil {
				t.Fatal(err)
			}
			info, key, err := savedLogIdentity(root, name)
			if err != nil {
				t.Fatal(err)
			}
			s := &FileSink{retention: &fileRetention{archive: root}, tiered: &tieredStore{policy: TierPolicy{SegmentBytes: 4096}}}
			_, whole, proof, err := s.readMembersLocked(historySegment{name: name, info: info, key: key})
			if err != nil || whole != int64(len(complete)) {
				t.Fatalf("fixture lacked a proved torn tail: %d bytes, %v", whole, err)
			}
			changed := bytes.Clone(disk)
			switch change {
			case "same file grew":
				changed = append(changed, 0)
			case "same size replacement":
				if err := root.Rename(name, "original"); err != nil {
					t.Fatal(err)
				}
				changed[0] ^= 0x80
			case "same size rewrite":
				changed[0] ^= 0x80
			case "sealed after proof":
				if err := root.WriteFile(indexName(0), []byte("new sealing evidence"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := root.WriteFile(name, changed, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(filepath.Join(dir, name), info.ModTime(), info.ModTime()); err != nil {
				t.Fatal(err)
			}
			if err := truncateIn(s.retention, proof, whole); !errors.Is(err, errRetainedHistoryChanged) {
				t.Errorf("repair accepted a changed source: %v", err)
			}
			if got, err := root.ReadFile(name); err != nil || !bytes.Equal(got, changed) {
				t.Fatalf("unproved replacement bytes changed: %d bytes, %v", len(got), err)
			}
		})
	}
}

func TestTieredRetentionUsesEncodedMemberSize(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records"), 64<<20, TierPolicy{SegmentBytes: 4096})
	s.MaxLine = 6000 // Measure the full fixture row, above the ordinary shrink threshold.
	for _, message := range []string{strings.Repeat("a", 5000), strings.Repeat("b", 5000)} {
		if err := s.Write(tierRecord(LevelWarn, message)); err != nil {
			t.Fatal(err)
		}
	}
	row := recoveryRow(t, strings.Repeat("c", 5000))
	s.mu.Lock()
	previous := s.tiered.activeDisk + s.retention.segments[0].info.Size()
	stamped := s.stampLocked(row)
	s.mu.Unlock()
	maxUse := previous + int64(len(recoveryMember(t, stamped)))
	if maxUse >= int64(len(stamped)) {
		t.Fatal("fixture did not distinguish compressed and logical lengths")
	}
	if err := s.SetRetention(LogsRetention{MaxUse: maxUse}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(tierRecord(LevelWarn, strings.Repeat("c", 5000))); err != nil {
		t.Fatalf("encoded member fits without eviction: %v", err)
	}
	usage, err := s.Usage()
	if err != nil || usage.Usage == nil {
		t.Fatalf("exact encoded retention: %+v, %v", usage, err)
	}
	if usage.Usage.RetainedBytes != maxUse || len(allRows(t, s)) != 3 {
		t.Fatalf("retained %d encoded bytes, want %d with all three rows", usage.Usage.RetainedBytes, maxUse)
	}
}

func TestTieredSealAndCloseDiagnosticsReleaseSinkMutex(t *testing.T) {
	for _, during := range []string{"seal", "close"} {
		t.Run(during, func(t *testing.T) {
			var s *FileSink
			var reports []error
			s, _ = openTiered(t, filepath.Join(t.TempDir(), "records"), 64<<20, TierPolicy{
				SegmentBytes: 4096,
				Report: func(err error) {
					reports = append(reports, err)
					if !s.mu.TryLock() {
						t.Error("store report ran under the sink mutex")
						return
					}
					s.mu.Unlock()
					_ = s.TierStats()
				},
			})
			if err := s.Write(tierRecord(LevelWarn, strings.Repeat("a", 5000))); err != nil {
				t.Fatal(err)
			}
			if during == "seal" {
				if err := s.retention.archive.Mkdir(indexName(0)+tmpSuffix, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := s.Write(tierRecord(LevelWarn, strings.Repeat("b", 5000))); err != nil {
					t.Fatalf("optional index error prevented append: %v", err)
				}
			} else {
				// Close's final sync sees a real closed descriptor while the
				// caller still owns normal sink shutdown.
				if err := s.tiered.active.Close(); err != nil {
					t.Fatal(err)
				}
				if err := s.Close(); !errors.Is(err, os.ErrClosed) {
					t.Fatalf("close did not retain the actual file error: %v", err)
				}
			}
			if len(reports) != 1 {
				t.Fatalf("wanted one synchronous diagnostic: %v", reports)
			}
		})
	}
}

func TestTieredFlushSplitsAtRecoverableBoundaries(t *testing.T) {
	const recordCount = 24
	for _, interrupted := range []bool{false, true} {
		t.Run(fmt.Sprintf("interrupted=%v", interrupted), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			var reports []error
			policy := TierPolicy{SegmentBytes: 4096, BatchBytes: 4 << 20, Report: func(err error) { reports = append(reports, err) }}
			s, _ := openTiered(t, path, 64<<20, policy)
			s.MaxLine = 64 << 10
			app := tierEmitter(t, "app")
			var want []string
			for i := range recordCount {
				message := strings.Repeat(string(rune('a'+i)), 60<<10)
				want = append(want, message)
				if err := s.AdmitAttributed(tierRecord(LevelWarn, message), app); err != nil {
					t.Fatal(err)
				}
			}
			s.tiered.qmu.Lock()
			queued := slices.Clone(s.tiered.queue)
			s.tiered.qmu.Unlock()
			if len(queued) != recordCount {
				t.Fatalf("fixture retained %d admitted rows in the pending batch", len(queued))
			}
			limit := s.tiered.gzipReadLimit()
			var firstSize int64
			var firstRows int
			for _, row := range queued {
				line, err := s.encodeTierRow(row)
				if err != nil {
					t.Fatal(err)
				}
				if int64(len(line)) > limit-firstSize {
					break
				}
				firstSize += int64(len(line))
				firstRows++
			}
			if firstRows == 0 || firstRows == recordCount {
				t.Fatalf("fixture must cross a complete-row boundary, first %d of %d", firstRows, recordCount)
			}
			var writeCause *os.PathError
			if interrupted {
				name := fmt.Sprintf("%020d%s", firstSize, gzSegmentSuffix)
				if err := s.retention.archive.Mkdir(name, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := s.Flush(); !errors.As(err, &writeCause) || filepath.Base(writeCause.Path) != name {
					t.Fatalf("an occupied second segment did not stop the batch: %v", err)
				}
				if err := s.retention.archive.Remove(name); err != nil {
					t.Fatal(err)
				}
				want = want[:firstRows]
			} else if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			s.tiered.engine.mu.Lock()
			pending := s.tiered.engine.apps[app.Program].pending
			s.tiered.engine.mu.Unlock()
			if pending != 0 {
				t.Fatalf("an interrupted or completed batch retained reservations: %d bytes", pending)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if interrupted {
				wantReport := fmt.Sprintf("saving stopped, rows not saved: %d, rows that may be saved: 0", recordCount-firstRows)
				if len(reports) != 1 || !errors.Is(reports[0], writeCause) || !strings.Contains(reports[0].Error(), wantReport) {
					t.Fatalf("the interrupted batch reports did not account for the unwritten suffix: %v", reports)
				}
			} else if len(reports) != 0 {
				t.Fatalf("the completed batch reported a failure: %v", reports)
			}
			policy.Report = nil
			again, _ := openTiered(t, path, 64<<20, policy)
			rows := allRows(t, again)
			if len(rows) != len(want) {
				t.Fatalf("reopened %d rows, want %d", len(rows), len(want))
			}
			for i, row := range rows {
				if row.Record.Msg != want[i] {
					t.Fatalf("row %d not in admitted FIFO order", i)
				}
			}
		})
	}
}

func TestTieredRejectsSingleRowLargerThanRecoverableMember(t *testing.T) {
	var reports []error
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records"), 64<<20, TierPolicy{
		SegmentBytes: 4096, Report: func(err error) { reports = append(reports, err) },
	})
	for _, message := range []string{"existing first", "existing second"} {
		if err := s.Write(tierRecord(LevelWarn, message)); err != nil {
			t.Fatal(err)
		}
	}
	before := s.TierStats().Written
	limit := int(s.tiered.gzipReadLimit())
	tooLarge := tierRecord(LevelWarn, strings.Repeat("x", limit+1))
	if err := s.WriteAttributedExact(tooLarge, tierEmitter(t, "app"), limit+4096); !errors.Is(err, ErrLineCap) {
		t.Errorf("unrecoverable row was admitted: %v", err)
	}
	if s.TierStats().Written != before || len(allRows(t, s)) != 2 {
		t.Fatal("refused oversized row wrote or removed history")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 || !errors.Is(reports[0], ErrLineCap) ||
		!strings.Contains(reports[0].Error(), "saving stopped, rows not saved: 1, rows that may be saved: 0") {
		t.Fatalf("the oversized row was not reported as unsaved: %v", reports)
	}
}
