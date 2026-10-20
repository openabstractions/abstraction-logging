//go:build windows

package store

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	"golang.org/x/sys/windows"
)

func TestDamagedLogLimitsReadSavedHistoryWithoutActiveFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	raw := recoveryRow(t, "saved before the writer could open")
	disk := recoveryMember(t, raw)
	prior := writeRecoverySegment(t, archive, 0, disk, now)
	active := filepath.Join(archive, fmt.Sprintf("%020d%s", len(raw), gzSegmentSuffix))
	// A differently cased directory is outside the segment roster, while
	// ordinary Windows name lookup still refuses exclusive creation there.
	occupied := filepath.Join(archive, strings.ToUpper(filepath.Base(active)))
	if err := os.Mkdir(occupied, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(active); errors.Is(err, os.ErrNotExist) {
		t.Skip("the temporary folder uses case-sensitive name lookup")
	} else if err != nil {
		t.Fatal(err)
	}
	var reports []string
	s, _ := openTiered(t, path, 1<<20, TierPolicy{
		Now: func() time.Time { return now }, SegmentBytes: 8192,
		Report: func(err error) { reports = append(reports, err.Error()) },
	})
	s.mu.Lock()
	coldReadOnly := s.f == nil && s.tiered.active == nil && s.tiered.activeBase == int64(len(raw))
	s.mu.Unlock()
	if !coldReadOnly {
		t.Fatal("startup did not exercise the writer creation refusal at the saved end")
	}
	first, err := s.ScanApplicationHistory("")
	if err != nil || first.Outcome != wire.PageOutcomePage || !first.AtEnd || len(first.Rows) != 1 ||
		first.Rows[0].Record.Msg != "saved before the writer could open" {
		t.Fatalf("scan with a refused writer: %+v, %v", first, err)
	}
	seek, outcome := s.SeekApplicationHistory(now)
	if outcome != wire.PageOutcomePage || seek != first.Rows[0].Before {
		t.Fatalf("seek with a refused writer: %q, %v", seek, outcome)
	}
	usage, err := s.Usage()
	if err != nil || usage.Usage == nil || usage.Usage.RetainedBytes != int64(len(disk)) {
		t.Fatalf("usage with a refused writer: %+v, %v", usage, err)
	}
	if err := s.Write(tierRecord(LevelWarn, "refused before the active name cleared")); err == nil {
		t.Fatal("write succeeded while active creation stayed refused")
	}
	if err := os.Remove(occupied); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(tierRecord(LevelWarn, "saved after the active name cleared")); err != nil {
		t.Fatal(err)
	}
	next, err := s.ScanApplicationHistory(first.Next)
	if err != nil || next.Outcome != wire.PageOutcomePage || !next.AtEnd || len(next.Rows) != 1 ||
		next.Rows[0].Before != first.Next || next.Rows[0].Record.Msg != "saved after the active name cleared" {
		t.Fatalf("reopened writer did not continue at the saved position: %+v, %v", next, err)
	}
	if got, err := os.ReadFile(prior); err != nil || !bytes.Equal(got, disk) {
		t.Fatalf("writer recovery changed completed history: %d bytes, %v", len(got), err)
	}
	if len(reports) != 2 || !strings.Contains(reports[0], "saving stopped") ||
		!strings.Contains(reports[1], "saving resumed, rows not saved: 1, rows that may be saved: 0") {
		t.Fatalf("writer lifecycle reports: %v", reports)
	}
}

func TestLegacyActiveMigrationRefusalKeepsCompletedHistory(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	first := recoveryRow(t, "completed before legacy migration")
	disk := recoveryMember(t, first)
	completed := writeRecoverySegment(t, archive, 0, disk, at)
	old := recoveryRow(t, "unmigrated legacy row")
	if err := os.WriteFile(path, old, 0o600); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if h != windows.InvalidHandle {
			_ = windows.CloseHandle(h)
		}
	})
	var reports []string
	policy := TierPolicy{Now: func() time.Time { return at }, Report: func(err error) { reports = append(reports, err.Error()) }}
	s, _ := openTiered(t, path, 1<<20, policy)
	before := scanGapHistory(t, s, "")
	if before.Outcome != wire.PageOutcomePage || !before.KnownGap || before.AtEnd || len(before.Rows) != 1 ||
		before.Rows[0].Record.Msg != "completed before legacy migration" {
		t.Fatalf("legacy failure hid the confirmed prefix or reported a complete history: %+v", before)
	}
	if gap := scanGapHistory(t, s, before.Next); gap.Outcome != wire.PageOutcomeGap || len(gap.Rows) != 0 || gap.SkipTo != "" {
		t.Fatalf("legacy failure advanced past unadmitted history: %+v", gap)
	}
	if usage, err := s.Usage(); err != nil || usage.Outcome != wire.HistoryUsageOutcomeUnavailable {
		t.Fatalf("usage reported an exact total before legacy admission: %+v, %v", usage, err)
	}
	if err := s.Write(tierRecord(LevelWarn, "refused direct row")); err == nil {
		t.Fatal("an append overtook the refused legacy source")
	}
	for name, want := range map[string][]byte{path: old, completed: disk} {
		got, err := os.ReadFile(name)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("refused legacy migration changed %s: %v", filepath.Base(name), err)
		}
	}
	if err := windows.CloseHandle(h); err != nil {
		t.Fatal(err)
	}
	h = windows.InvalidHandle
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if len(reports) == 0 || !strings.Contains(reports[0], "complete legacy active history migration") {
		t.Fatalf("the host did not report the failed legacy move: %v", reports)
	}
	resumed, _ := openTiered(t, path, 1<<20, policy)
	if err := resumed.Write(tierRecord(LevelWarn, "saved after legacy admission")); err != nil {
		t.Fatal(err)
	}
	rows := allRows(t, resumed)
	if len(rows) != 3 || rows[0].Record.Msg != "completed before legacy migration" || rows[1].Record.Msg != "unmigrated legacy row" ||
		rows[2].Record.Msg != "saved after legacy admission" || rows[0].After != rows[1].Before || rows[1].After != rows[2].Before {
		t.Fatalf("restart did not admit the preserved legacy row at its own position: %+v", rows)
	}
}

func TestRetainedHistoryResumesAfterPendingSourceIsRemoved(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	age := 24 * time.Hour
	clock := &tierClock{now: at}
	first := recoveryRow(t, "older retained row")
	second := recoveryRow(t, "younger retained row")
	older := writeRecoverySegment(t, archive, 0, recoveryMember(t, first), at.Add(-2*age))
	writeRecoverySegment(t, archive, int64(len(first)), recoveryMember(t, second), at.Add(age))
	member := recoveryMember(t, recoveryRow(t, "row before an interrupted write"))
	torn := writeRecoverySegment(t, archive, int64(len(first)+len(second)), slices.Concat(member, member[:len(member)-4]), at)
	ready := false
	policy := TierPolicy{Now: clock.Now, BatchInterval: time.Hour}
	s, err := openRetained(path, ResolvedLogsRetention{MaxRetention: &age}, &policy, func(*os.Root) (bool, error) {
		if !ready {
			return true, os.ErrPermission
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	reserved := scanGapHistory(t, s, EndCursor).Next
	ready = true
	if err := s.Collect(); !errors.Is(err, errHistoryStartupRepairPending) {
		t.Fatalf("removing another segment discharged the deferred source: %v", err)
	}
	if _, err := os.Lstat(older); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retention did not remove the unrelated expired segment: %v", err)
	}
	prefix := scanGapHistory(t, s, "")
	if len(prefix.Rows) != 1 || prefix.Rows[0].Record.Msg != "younger retained row" {
		t.Fatalf("retention did not preserve the healthy prefix: %+v", prefix)
	}
	clock.Add(age)
	if err := s.Write(tierRecord(LevelWarn, "saved after retiring the deferred source")); err != nil {
		t.Fatalf("ordinary retention could not clear the deferred source: %v", err)
	}
	if _, err := os.Lstat(torn); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the exact deferred source survived retention: %v", err)
	}
	gap := scanGapHistory(t, s, prefix.Next)
	requireGapHistory(t, gap, reserved)
	resumed := scanGapHistory(t, s, reserved)
	if !resumed.AtEnd || len(resumed.Rows) != 1 || resumed.Rows[0].Before != reserved ||
		resumed.Rows[0].Record.Msg != "saved after retiring the deferred source" {
		t.Fatalf("the resumed write reused the deferred source's reserved positions: %+v", resumed)
	}
}

func TestDamagedLogLimitsRetryDeniedRemovalWithoutClosingHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	broken := []byte(strings.Repeat("damaged body", 384))
	old := writeRecoverySegment(t, archive, 0, broken, now.Add(-48*time.Hour))
	healthy := recoveryMember(t, recoveryRow(t, "earlier healthy row"))
	good := writeRecoverySegment(t, archive, 1<<16, healthy, now)
	name, err := windows.UTF16PtrFromString(old)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if handle != windows.InvalidHandle {
			windows.CloseHandle(handle)
		}
	}()
	var reports []string
	s, _ := openTiered(t, path, 1<<20, TierPolicy{
		Now: func() time.Time { return now }, SegmentBytes: 8192,
		Report: func(err error) { reports = append(reports, err.Error()) },
	})
	age := time.Hour
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxRetention: &age}); err != nil {
		t.Fatalf("age-only collection prevented a fitting write: %v", err)
	}
	if err := s.Write(tierRecord(LevelWarn, "fits while age removal is blocked")); err != nil {
		t.Fatal(err)
	}
	seek, outcome := s.SeekApplicationHistory(now)
	if outcome != wire.PageOutcomePage {
		t.Fatalf("healthy history unreadable during removal failure: %v", outcome)
	}
	page, err := s.Read(seek, 16, 8192)
	if err != nil || len(page.Records) != 2 || page.Records[0].Msg != "earlier healthy row" {
		t.Fatalf("saved rows during removal failure: %+v, %v", page, err)
	}
	s.mu.Lock()
	cap := s.tiered.activeDisk + int64(len(broken)+len(healthy))
	s.mu.Unlock()
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxRetention: &age, MaxUse: &cap}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(tierRecord(LevelWarn, "cannot fit under the byte limit")); !errors.Is(err, ErrRetentionRecord) {
		t.Fatalf("write with an occupied oldest segment: %v", err)
	}
	if got, err := os.ReadFile(old); err != nil || !bytes.Equal(got, broken) {
		t.Fatalf("blocked removal changed old bytes: %d bytes, %v", len(got), err)
	}
	if got, err := os.ReadFile(good); err != nil || !bytes.Equal(got, healthy) {
		t.Fatalf("size collection bypassed its oldest file: %d bytes, %v", len(got), err)
	}
	if err = windows.CloseHandle(handle); err != nil {
		t.Fatal(err)
	}
	handle = windows.InvalidHandle
	if err := s.Write(tierRecord(LevelWarn, "saved on the next attempt")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("due segment remained after its sharing hold cleared: %v", err)
	}
	rows := allRows(t, s)
	if len(rows) != 3 || rows[2].Record.Msg != "saved on the next attempt" {
		t.Fatalf("retry replayed a refused row or lost healthy rows: %+v", rows)
	}
	var stopped, resumed int
	for _, report := range reports {
		if strings.Contains(report, "saving stopped, rows not saved: 1, rows that may be saved: 0") {
			stopped++
		}
		if strings.Contains(report, "saving resumed, rows not saved: 1, rows that may be saved: 0") {
			resumed++
		}
	}
	if stopped != 1 || resumed != 1 {
		t.Fatalf("expected one stop and one resume: %v", reports)
	}
}

func TestDamagedLogLimitsZeroSizeAttemptsEveryCompletedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	old := writeRecoverySegment(t, archive, 0, []byte("damaged oldest log"), now)
	good := writeRecoverySegment(t, archive, 8192, recoveryMember(t, recoveryRow(t, "newer saved row")), now)
	hold, err := os.Open(old)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	zero := int64(0)
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxUse: &zero}); !errors.Is(err, ErrRetentionRecord) {
		t.Fatalf("zero size did not report the blocked oldest file: %v", err)
	}
	if _, err := os.Lstat(good); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("zero size skipped a newer removable file: %v", err)
	}
	if err := s.Write(tierRecord(LevelWarn, "zero saves nothing")); !errors.Is(err, ErrRetentionRecord) {
		t.Fatalf("a direct write succeeded under zero size: %v", err)
	}
	if err := hold.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Collect(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("zero size did not remove the released file: %v", err)
	}
	if err := s.SetResolvedRetention(ResolvedLogsRetention{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(tierRecord(LevelWarn, "unlimited again")); err != nil {
		t.Fatal(err)
	}
	if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "unlimited again" {
		t.Fatalf("raising the limit restored an old or refused row: %+v", rows)
	}
}

func TestDamagedLogLimitsZeroSizeReportsBlockedEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	empty := writeRecoverySegment(t, archive, 0, nil, now)
	hold, err := os.Open(empty)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	zero := int64(0)
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxUse: &zero}); !errors.Is(err, ErrRetentionRecord) {
		t.Fatalf("zero size hid the failed removal of an empty segment: %v", err)
	}
	if info, err := os.Lstat(empty); err != nil || info.Size() != 0 {
		t.Fatalf("the held empty segment changed: %v, %v", info, err)
	}
	if err := hold.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Collect(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(empty); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the empty segment remained after its sharing hold cleared: %v", err)
	}
}

func TestDamagedLogLimitsStillCollectDueFilesWhenActiveRepairFails(t *testing.T) {
	for _, zero := range []bool{false, true} {
		t.Run(fmt.Sprintf("zero=%v", zero), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			archive := path + ".history"
			if err := os.Mkdir(archive, 0o700); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			old := writeRecoverySegment(t, archive, 0, []byte("damaged older segment"), now.Add(-48*time.Hour))
			newerBytes := recoveryMember(t, recoveryRow(t, "newer saved segment"))
			newer := writeRecoverySegment(t, archive, 8192, newerBytes, now)
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
			if err := s.Write(tierRecord(LevelWarn, "first active row")); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			writer := &failingTierWriter{File: s.f, partial: true, refuseCut: true}
			s.tiered.active = writer
			s.mu.Unlock()
			defer func() {
				s.mu.Lock()
				writer.refuseCut = false
				s.mu.Unlock()
			}()
			if err := s.Write(tierRecord(LevelWarn, "failed active row")); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("fixture did not leave active repair owed: %v", err)
			}
			s.mu.Lock()
			size := s.tiered.retainedActiveBytesLocked() + int64(len(newerBytes))
			s.mu.Unlock()
			age := time.Hour
			if zero {
				size = 0
			}
			if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxUse: &size, MaxRetention: &age}); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("collection lost the active repair failure: %v", err)
			}
			if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("active repair stopped an independently due removal: %v", err)
			}
			if !zero {
				if err := s.Write(tierRecord(LevelWarn, "another refused row")); !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("the unfinished cut let a new write through: %v", err)
				}
			}
			if zero {
				if _, err := os.Lstat(newer); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("zero size left a removable completed file: %v", err)
				}
			} else if got, err := os.ReadFile(newer); err != nil || !bytes.Equal(got, newerBytes) {
				t.Fatalf("ordinary size collection evicted an unexpired file with active repair still owed: %v", err)
			}
		})
	}
}

func TestUncertainMemberKeepsCompletedLogLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	firstDisk := recoveryMember(t, recoveryRow(t, "oldest completed row"))
	old := writeRecoverySegment(t, archive, 0, firstDisk, now)
	newerDisk := recoveryMember(t, recoveryRow(t, "later completed row"))
	newer := writeRecoverySegment(t, archive, 8192, newerDisk, now)
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	if err := s.Write(tierRecord(LevelWarn, "already saved in the active file")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	writer := &failingTierWriter{File: s.f, partial: true, refuseCut: true}
	s.tiered.active = writer
	s.mu.Unlock()
	if err := s.Write(tierRecord(LevelWarn, "currently uncertain")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("failed active member: %v", err)
	}
	s.mu.Lock()
	physicalActive := s.tiered.retainedActiveBytesLocked()
	knownActive := s.tiered.activeDisk
	s.mu.Unlock()
	size := int64(len(firstDisk)+len(newerDisk)) + knownActive
	if physicalActive <= knownActive || physicalActive+int64(len(newerDisk)) > size {
		t.Fatal("fixture needs uncertain bytes to put the existing store above its limit")
	}
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxUse: &size}); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("collection lost the active repair failure: %v", err)
	}
	if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the size limit ignored bytes in doubt: %v", err)
	}
	if got, err := os.ReadFile(newer); err != nil || !bytes.Equal(got, newerDisk) {
		t.Fatalf("size collection changed a later file: %v", err)
	}
	seek, outcome := s.SeekApplicationHistory(now)
	page, err := s.Read(seek, 16, 8192)
	if outcome != wire.PageOutcomePage || err != nil || len(page.Records) != 2 ||
		page.Records[1].Msg != "already saved in the active file" {
		t.Fatalf("collection exposed the uncertain member or hid saved history: %+v, %v, %v", page, outcome, err)
	}
}

func TestDamagedLogLimitsDeferRepairWhileAnotherWriterHasFileOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	saved := recoveryMember(t, recoveryRow(t, "complete member in the old file"))
	last := recoveryMember(t, recoveryRow(t, "interrupted final member"))
	bytesOnDisk := slices.Concat(saved, last[:len(last)-4])
	segment := writeRecoverySegment(t, archive, 0, bytesOnDisk, now)
	writer, err := os.OpenFile(segment, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	s.mu.Lock()
	blocked := len(s.retention.segments) == 1 && s.retention.segments[0].blocked
	s.mu.Unlock()
	if !blocked {
		t.Fatal("repair proceeded with another writer holding the file")
	}
	if got, err := os.ReadFile(segment); err != nil || !bytes.Equal(got, bytesOnDisk) {
		t.Fatalf("blocked repair changed the file: %v", err)
	}
}
