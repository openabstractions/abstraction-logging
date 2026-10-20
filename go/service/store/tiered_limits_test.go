package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func TestDamagedLogLimitsApplyAgeAndSize(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("damaged removal requires the platform-specific protection")
	}
	for _, limit := range []string{"age", "size"} {
		t.Run(limit, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			archive := path + ".history"
			if err := os.Mkdir(archive, 0o700); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			// A genuine gzip member with an unreadable checksum and
			// substantially more disk bytes than two small log members.
			raw := make([]byte, 4096)
			random := rand.New(rand.NewPCG(1234, 5678))
			for i := range raw {
				raw[i] = byte(random.Uint32())
			}
			broken := recoveryMember(t, raw)
			broken[len(broken)-8] ^= 0x80
			badPath := writeRecoverySegment(t, archive, 0, broken, now.Add(-48*time.Hour))
			good := recoveryRow(t, "saved healthy row beside damaged history")
			goodDisk := recoveryMember(t, good)
			goodPath := writeRecoverySegment(t, archive, int64(len(raw)), goodDisk, now)
			sink, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, TierPolicy{
				Now: func() time.Time { return now }, SegmentBytes: 8192, BatchInterval: time.Hour,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { sink.Close() })
			if got, err := os.ReadFile(badPath); err != nil || !bytes.Equal(got, broken) {
				t.Fatalf("damage alone changed stored bytes: %d bytes, %v", len(got), err)
			}

			age := 12 * time.Hour
			size := int64(len(broken) - 1)
			limits := ResolvedLogsRetention{MaxRetention: &age}
			if limit == "size" {
				limits = ResolvedLogsRetention{MaxUse: &size}
			}
			collectErr := sink.SetResolvedRetention(limits)
			writeErr := sink.Write(tierRecord(LevelWarn, "first new row after retention"))
			_, statErr := os.Lstat(badPath)
			if collectErr != nil || writeErr != nil || !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("due damaged history: collection %v, new write %v, segment %v", collectErr, writeErr, statErr)
			}
			if got, err := os.ReadFile(goodPath); err != nil || !bytes.Equal(got, goodDisk) {
				t.Fatalf("retention changed newer healthy bytes: %d bytes, %v", len(got), err)
			}
			rows := allRows(t, sink)
			if len(rows) != 2 || rows[0].Record.Msg != "saved healthy row beside damaged history" ||
				rows[1].Record.Msg != "first new row after retention" {
				t.Fatalf("healthy saved and new rows: %+v", rows)
			}
		})
	}
}

func TestDamagedLogLimitsKeepReadableSegmentWhenIndexIsUnavailable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	disk := recoveryMember(t, recoveryRow(t, "readable without an index"))
	segment := writeRecoverySegment(t, archive, 0, disk, now)
	index := filepath.Join(archive, indexName(0))
	if err := os.Mkdir(index, 0o700); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		var reports []string
		sink, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, TierPolicy{
			Now: func() time.Time { return now }, SegmentBytes: 8192, BatchInterval: time.Hour,
			Report: func(err error) { reports = append(reports, err.Error()) },
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { sink.Close() })
		page, err := sink.Read("", 16, 8192)
		if err != nil || len(page.Records) != 1 || page.Records[0].Msg != "readable without an index" {
			t.Fatalf("readable segment opened with unusable sidecar: %+v, %v", page, err)
		}
		if got, err := os.ReadFile(segment); err != nil || !bytes.Equal(got, disk) {
			t.Fatalf("unusable sidecar changed segment bytes: %d bytes, %v", len(got), err)
		}
		if info, err := os.Lstat(index); err != nil || !info.IsDir() {
			t.Fatalf("unusable sidecar name was replaced: %v, %v", info, err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		if len(reports) != 1 || !strings.Contains(reports[0], "history index") {
			t.Fatalf("expected one index diagnostic on startup: %v", reports)
		}
	}
}

func TestDamagedLogLimitsKeepRecoveredTailPositionAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	first := recoveryRow(t, "original row in recovered tail")
	valid := recoveryMember(t, first)
	broken := bytes.Clone(valid)
	broken[len(broken)-8] ^= 0x80
	oldSegment := writeRecoverySegment(t, archive, 0, broken, now.Add(-time.Hour))
	policy := TierPolicy{Now: func() time.Time { return now }, SegmentBytes: 8192, BatchInterval: time.Hour}
	sink, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Write(tierRecord(LevelWarn, "new row after the reserved range")); err != nil {
		sink.Close()
		t.Fatal(err)
	}
	sink.mu.Lock()
	newBase := sink.tiered.activeBase
	sink.mu.Unlock()
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(oldSegment); err != nil || !bytes.Equal(got, broken) {
		t.Fatalf("startup and append changed old bytes: %d bytes, %v", len(got), err)
	}
	writeRecoverySegment(t, archive, 0, valid, now.Add(-time.Hour))
	reopened, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, policy)
	if err != nil {
		t.Fatalf("recovered segment prevented reopening: old row %d bytes, new offset %d: %v", len(first), newBase, err)
	}
	t.Cleanup(func() { reopened.Close() })
	if newBase < int64(len(first)) {
		t.Fatalf("reused old positions: old row %d bytes, new offset %d", len(first), newBase)
	}
	reopened.mu.Lock()
	nextBase := reopened.tiered.activeBase
	reopened.mu.Unlock()
	if nextBase <= newBase {
		t.Fatalf("restart reused the new row position: %d <= %d", nextBase, newBase)
	}
	if got, err := os.ReadFile(oldSegment); err != nil || !bytes.Equal(got, valid) {
		t.Fatalf("reopen changed recovered segment: %d bytes, %v", len(got), err)
	}
}

func TestDamagedLogLimitsExcludeCorruptIndexFromApplicationQuota(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	a, b := tierEmitter(t, "app-a"), tierEmitter(t, "app-b")
	row := func(em Emitter, text string) []byte {
		t.Helper()
		p, err := encodeAttributed(recoveryRow(t, text), em, 65536)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := row(a, "healthy older application row")
	goodDisk := recoveryMember(t, first)
	good := writeRecoverySegment(t, archive, 0, goodDisk, now)
	random := rand.New(rand.NewPCG(1234, 5678))
	var noise strings.Builder
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	for range 2500 {
		noise.WriteByte(alphabet[random.IntN(len(alphabet))])
	}
	raw := append(row(a, noise.String()), row(b, "another app in the same damaged segment")...)
	badDisk := recoveryMember(t, raw)
	badDisk[len(badDisk)-8] ^= 0x80
	base := int64(len(first))
	bad := writeRecoverySegment(t, archive, base, badDisk, now)
	index, err := json.Marshal(buildIndex(raw, int64(len(badDisk)), now))
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(archive, indexName(base)), index, 0o600); err != nil {
		t.Fatal(err)
	}
	stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return now }}}
	newer := stamp.stampLocked(row(tierEmitter(t, "app-c"), "newest healthy row has a saved time"))
	writeRecoverySegment(t, archive, base+int64(len(raw)), recoveryMember(t, newer), now)
	s, _ := openTiered(t, path, 1<<20, TierPolicy{
		Now: func() time.Time { return now }, SegmentBytes: 8192, ApplicationQuota: 1024,
		Report: func(err error) {
			if !strings.Contains(err.Error(), "preserved unreadable history segment") {
				t.Error(err)
			}
		},
	})
	s.mu.Lock()
	startupDecoded := s.retention.segments[1].blocked
	s.mu.Unlock()
	if startupDecoded {
		t.Fatal("startup consumed the deferred quota verification fixture")
	}
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "new healthy application row"), a); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string][]byte{good: goodDisk, bad: badDisk} {
		if got, err := os.ReadFile(name); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("app quota changed %s: %d bytes, %v", filepath.Base(name), len(got), err)
		}
	}
	s.mu.Lock()
	held, keptA, keptB := s.retention.segments[1].blocked, s.keptLocked(a.Program), s.keptLocked(b.Program)
	s.mu.Unlock()
	if !held || keptA <= 0 || keptA > 1024 || keptB != 0 {
		t.Fatalf("app quota counted damaged rows: held=%v app-a=%d app-b=%d", held, keptA, keptB)
	}
}

func TestDamagedLogLimitsOpenWithNonregularSegment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	older := recoveryRow(t, "earlier healthy row")
	writeRecoverySegment(t, archive, 0, recoveryMember(t, older), now.Add(-time.Hour))
	bad := filepath.Join(archive, "00000000000000008192.jsonl.gz")
	if err := os.Mkdir(bad, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(bad, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	writeRecoverySegment(t, archive, 16384, recoveryMember(t, recoveryRow(t, "later healthy row")), now)
	var reports []error
	s, _ := openTiered(t, path, 1<<20, TierPolicy{
		Now: func() time.Time { return now }, Report: func(err error) { reports = append(reports, err) },
	})
	first, err := s.Read("", 16, 8192)
	if err != nil || len(first.Records) != 1 || first.Records[0].Msg != "earlier healthy row" {
		t.Fatalf("healthy history before the blocked entry: %+v, %v", first, err)
	}
	seek, outcome := s.SeekApplicationHistory(now)
	if outcome != wire.PageOutcomePage {
		t.Fatalf("seek after the blocked entry: %v", outcome)
	}
	last, err := s.Read(seek, 16, 8192)
	if err != nil || len(last.Records) != 1 || last.Records[0].Msg != "later healthy row" {
		t.Fatalf("healthy history after the blocked entry: %+v, %v", last, err)
	}
	if info, err := os.Lstat(bad); err != nil || !info.IsDir() {
		t.Fatalf("nonregular entry was removed: %v, %v", info, err)
	}
	if len(reports) != 1 || !strings.Contains(reports[0].Error(), filepath.Base(bad)) {
		t.Fatalf("nonregular entry diagnostics: %v", reports)
	}
}

func TestDamagedLogLimitsIgnoreAListedNameThatIsGone(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	path := writeRecoverySegment(t, dir, 8192, recoveryMember(t, recoveryRow(t, "surviving row")), at)
	archive, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	now := func() time.Time { return at }
	s := &FileSink{
		retention: &fileRetention{archive: archive, now: now},
		tiered: &tieredStore{policy: TierPolicy{
			Now: now, SegmentBytes: 8192,
			Report: func(err error) { t.Error(err) },
		}},
	}
	s.openTieredLocked([]string{"00000000000000000000.jsonl.gz", filepath.Base(path)})
	if got := s.retention.segments; len(got) != 1 || got[0].base != 8192 || got[0].blocked {
		t.Fatalf("a disappeared name hid existing history or became a blocked reservation: %+v", got)
	}
}

func TestDamagedLogLimitsKeepSavedTimeFloorBehindBlockedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	earlier := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	savedAt := earlier.Add(time.Hour)
	stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return savedAt }}}
	saved := stamp.stampLocked(recoveryRow(t, "saved before the damaged tail"))
	writeRecoverySegment(t, archive, 0, recoveryMember(t, saved), savedAt)
	writeRecoverySegment(t, archive, int64(len(saved)), []byte("damaged tail"), savedAt)
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return earlier }, Report: func(error) {}})
	if err := s.Write(tierRecord(LevelWarn, "appended with the clock behind")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	got, ok := storedAt(s.tiered.activePlain)
	s.mu.Unlock()
	if !ok || !got.Equal(savedAt) {
		t.Fatalf("saved time floor was lost behind a damaged tail: %v", got)
	}
}

func TestDamagedLogLimitsReportWholeSegmentQuotaRemoval(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	app := tierEmitter(t, "app")
	row, err := encodeAttributed(recoveryRow(t, "the only row in the old segment"), app, 65536)
	if err != nil {
		t.Fatal(err)
	}
	old := writeRecoverySegment(t, archive, 0, recoveryMember(t, row), now)
	var reports []error
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(err error) { reports = append(reports, err) }})
	s.mu.Lock()
	removed, err := s.compactLocked(0, app.Program)
	s.unlockTieredDiagnostics()
	if err != nil || !removed {
		t.Fatalf("whole-segment compaction: %v, %v", removed, err)
	}
	var notice retainedLogRemoval
	if len(reports) != 1 || !errors.As(reports[0], &notice) ||
		notice.name != filepath.Base(old) || notice.limit != "application quota" {
		t.Fatalf("whole-segment removal was not reported: %v", reports)
	}
}

func TestDamagedLogLimitsOnlyCleanCanonicalRegularArtifacts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	canonical := filepath.Join(archive, indexName(0)+tmpSuffix)
	foreign := filepath.Join(archive, "foreign.tmp")
	dir := filepath.Join(archive, indexName(1)+tmpSuffix)
	data := []byte("ordinary fixture data")
	for _, name := range []string{canonical, foreign} {
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	var reports []error
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(err error) { reports = append(reports, err) }})
	if _, err := os.Lstat(canonical); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ordinary obsolete metadata was retained: %v", err)
	}
	if got, err := os.ReadFile(foreign); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("cleanup touched a foreign name: %v", err)
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		t.Fatalf("cleanup removed a folder: %v, %v", info, err)
	}
	if len(reports) != 1 || !strings.Contains(reports[0].Error(), filepath.Base(dir)) {
		t.Fatalf("artifact cleanup diagnostics: %v", reports)
	}
	if err := os.WriteFile(canonical, data, 0o600); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	err := s.writeIndexLocked(0, segmentIndex{Version: 1, Raw: 10, Disk: 20})
	s.mu.Unlock()
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("index write accepted an existing temporary file: %v", err)
	}
	if got, err := os.ReadFile(canonical); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("index write changed existing bytes: %v", err)
	}
}

func TestDamagedLogLimitsCleanOnlyTheFailedArtifactsRecordedFile(t *testing.T) {
	dir := t.TempDir()
	archive, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	r := &fileRetention{archive: archive}
	name, other := indexName(0)+tmpSuffix, indexName(1)+tmpSuffix
	data := []byte("temporary partial content")
	for _, artifact := range []string{name, other} {
		if err := archive.WriteFile(artifact, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	_, key, err := savedLogIdentity(archive, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.removeFailedLogArtifact(other, key, int64(len(data))); !errors.Is(err, errRetainedHistoryChanged) {
		t.Fatalf("cleanup accepted a different existing file: %v", err)
	}
	if err := r.removeFailedLogArtifact(name, key, int64(len(data)-1)); !errors.Is(err, errRetainedHistoryChanged) {
		t.Fatalf("cleanup accepted a different write length: %v", err)
	}
	if err := r.removeFailedLogArtifact(name, key, int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Lstat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the failed attempt retained its temporary file: %v", err)
	}
	if got, err := archive.ReadFile(other); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("cleanup changed a different file: %v", err)
	}
}

func TestDamagedLogLimitsUseKnownBytesWithAnUnknownTotal(t *testing.T) {
	for _, over := range []bool{false, true} {
		t.Run(fmt.Sprintf("known bytes exceed limit=%v", over), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			archive := path + ".history"
			if err := os.Mkdir(archive, 0o700); err != nil {
				t.Fatal(err)
			}
			now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			first := recoveryMember(t, recoveryRow(t, "earlier row"))
			second := recoveryMember(t, recoveryRow(t, "later row"))
			old := writeRecoverySegment(t, archive, 0, first, now)
			newer := writeRecoverySegment(t, archive, 8192, second, now)
			s, _ := openTiered(t, path, 1<<20, TierPolicy{})
			known, incoming := int64(len(first)+len(second)), int64(32)
			s.mu.Lock()
			s.retention.policy.MaxUse = known
			if over {
				s.retention.policy.MaxUse--
			}
			// A later entry's metadata query refused. Enter the ordinary size
			// pass with its actual known contributions and an unresolved total.
			err := s.collectTieredSizeLocked(known+incoming, incoming, os.ErrPermission)
			s.unlockTieredDiagnostics()
			if !errors.Is(err, ErrRetentionRecord) || !errors.Is(err, os.ErrPermission) {
				t.Fatalf("the unknown total was treated as available space: %v", err)
			}
			if over {
				if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("known overage did not remove the oldest file: %v", err)
				}
			} else if got, err := os.ReadFile(old); err != nil || !bytes.Equal(got, first) {
				t.Fatalf("a refused proposed member evicted a retained file: %v", err)
			}
			if got, err := os.ReadFile(newer); err != nil || !bytes.Equal(got, second) {
				t.Fatalf("size collection changed a later file whose removal was unproved: %v", err)
			}
		})
	}
}

func TestDamagedLogLimitsKeepStaleSizeOutOfEvictionProof(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	first := recoveryMember(t, recoveryRow(t, "earlier row"))
	second := recoveryMember(t, recoveryRow(t, "later row"))
	old := writeRecoverySegment(t, archive, 0, first, now)
	newer := writeRecoverySegment(t, archive, 8192, second, now)
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	closedArchive, err := os.OpenRoot(archive)
	if err != nil {
		t.Fatal(err)
	}
	if err := closedArchive.Close(); err != nil {
		t.Fatal(err)
	}
	const earlierObservation = 256
	known := int64(len(first) + len(second))
	s.mu.Lock()
	openArchive := s.retention.archive
	s.retention.archive = closedArchive
	s.retention.policy.MaxUse = known
	// Simulate an earlier larger metadata observation and an I/O failure
	// reading the current sizes. The admitted fixture files stay unchanged.
	s.retention.segments[1].observedBytes = int64(len(second)) + earlierObservation
	err = s.collectTieredLocked(32, 32)
	s.retention.archive = openArchive
	oldest, later := s.retention.segments[0], s.retention.segments[1]
	s.unlockTieredDiagnostics()
	if !errors.Is(err, ErrRetentionRecord) {
		t.Fatalf("a new append fit an unresolved total: %v", err)
	}
	if oldest.removeError != "" || later.countedBytes != int64(len(second)) {
		t.Fatalf("a stale estimate participated in eviction: removal=%q, counted=%d", oldest.removeError, later.countedBytes)
	}
	usage, err := s.Usage()
	if err != nil || usage.Usage == nil || usage.Usage.RetainedBytes != known+earlierObservation {
		t.Fatalf("usage lost the conservative estimate: %+v, %v", usage, err)
	}
	if got, err := os.ReadFile(old); err != nil || !bytes.Equal(got, first) {
		t.Fatalf("collection changed the oldest segment: %v", err)
	}
	if got, err := os.ReadFile(newer); err != nil || !bytes.Equal(got, second) {
		t.Fatalf("collection changed the later segment: %v", err)
	}
}

func TestDamagedLogLimitsObserveAgeWithoutAcquiringIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	archive := path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	data := recoveryMember(t, recoveryRow(t, "saved history without startup metadata"))
	saved := writeRecoverySegment(t, archive, 0, data, now.Add(-48*time.Hour))
	reports := make(chan error, 1)
	s, _ := openTiered(t, path, 1<<20, TierPolicy{Now: func() time.Time { return now }, Report: func(err error) {
		if strings.Contains(err.Error(), "age limit could not remove") {
			reports <- err
		}
	}})
	s.mu.Lock()
	segment := &s.retention.segments[0]
	// Retain the startup gap as if its metadata read had been unavailable.
	segment.info, segment.key, segment.blocked = nil, "", true
	segment.countedBytes, segment.observedBytes = 0, 0
	s.mu.Unlock()
	age := 24 * time.Hour
	if err := s.SetResolvedRetention(ResolvedLogsRetention{MaxRetention: &age}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reports:
	default:
		t.Fatal("an overdue name with readable metadata was not reported")
	}
	// A closed disposable archive handle gives an ordinary metadata I/O error
	// on the next pass without changing the saved file or its real archive.
	closedArchive, err := os.OpenRoot(archive)
	if err != nil {
		t.Fatal(err)
	}
	if err := closedArchive.Close(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	openArchive := s.retention.archive
	s.retention.archive = closedArchive
	err = s.collectTieredLocked(0, 0)
	s.retention.archive = openArchive
	held := s.retention.segments[0]
	s.unlockTieredDiagnostics()
	if err != nil || held.info != nil || held.key != "" || held.observedBytes != int64(len(data)) || held.countedBytes != 0 {
		t.Fatalf("failed metadata refresh lost the size or acquired an identity: %+v, %v", held, err)
	}
	if got, err := os.ReadFile(saved); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("an age observation changed history without its identity: %v", err)
	}
}
