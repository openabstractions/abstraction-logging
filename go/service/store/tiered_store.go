package store

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// A tiered store keeps the retained history as gzip segments in the history
// folder (ruling A5). Each batch is appended to the newest segment as one
// gzip member, so the bytes written are compressed bytes. A sealed segment
// has a small index beside it with its uncompressed size and each program's
// share, which the per-application quota and daily budget read. Cursors keep
// addressing positions in the uncompressed stream.

const (
	gzSegmentSuffix = ".jsonl.gz"
	indexSuffix     = ".idx"
	tmpSuffix       = ".tmp"
)

var errSegmentGap = errors.New("logging: history segment changed")

type segmentIndex struct {
	Version int              `json:"v"`
	Raw     int64            `json:"raw"`
	Disk    int64            `json:"disk"`
	Day     string           `json:"day"`
	Apps    map[string]int64 `json:"apps,omitempty"`
}

type tierLine struct {
	line     []byte
	program  string
	reserved int64
	level    Level
	fromApp  bool
	// charge is the program whose budget the line counts on (tierRow).
	charge string
}

type cachedSegment struct {
	key  string
	data []byte
}

type tierWriter interface {
	WriteAt([]byte, int64) (int, error)
	Truncate(int64) error
	Sync() error
	Stat() (os.FileInfo, error)
	Close() error
}

type tierSaveResult uint8

const (
	tierNotSaved tierSaveResult = iota
	tierMayBeSaved
	tierSaved
)

type unfinishedTierMember struct {
	bytes             int64
	rows              int
	mustSync, changed bool
	reported          bool
}

type tieredStore struct {
	policy TierPolicy
	engine *tierEngine

	active        tierWriter
	activeName    string
	activeBase    int64
	activeKey     string
	activePlain   []byte
	activeDisk    int64
	activeApps    map[string]int64
	activeStarted time.Time
	activeCut     bool
	// A collection can retry archive protection. Startup recovery and legacy
	// migration keep their frozen positions until another Open.
	archiveWriteErr error
	prepareArchive  func(*os.Root) (bool, error)
	legacyWriteErr  error
	legacyPending   bool
	// The attempted member stays outside the saved prefix until its cut is
	// confirmed. No new member or seal can overtake it.
	unfinished unfinishedTierMember

	cache   []cachedSegment
	written int64
	// diagnostics are detached from the mutation while the sink is locked and
	// delivered synchronously by the operation after releasing that lock.
	diagnostics []error

	lastSync                         time.Time
	dirty                            bool
	errorPending                     bool
	syncBlocked                      bool
	savingStopped                    bool
	unsavedRows, reportedUnsavedRows uint64

	qmu             sync.Mutex
	admissionClosed bool
	queue           []tierRow
	queued          int64

	// memory wakes ReadMemory waiters when a record enters a ring.
	memory *watch.Gate

	wake chan struct{}
	// busy restarts the batch clock the worker stopped while the store was
	// quiet (tier_quiet.go).
	busy     chan struct{}
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// OpenTieredFileSink opens the service-owned history as a tiered store: the
// memory ring, the persistence policy and gzip segments of TierPolicy. Its
// history, retention and attributed-write interfaces are those of
// OpenResolvedRetainedFileSink; AdmitAttributed applies the policy.
func OpenTieredFileSink(path string, limits ResolvedLogsRetention, tiers TierPolicy) (*FileSink, error) {
	return openRetained(path, limits, &tiers, prepareLockedLogHistoryArchive)
}

// OpenDefaultTieredFileSink opens a tiered store under storage's default
// retention. Zero fields of tiers take the TierPolicy defaults.
func OpenDefaultTieredFileSink(path string, tiers TierPolicy) (*FileSink, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	policy, err := DefaultLogsRetention(path)
	if err != nil {
		return nil, err
	}
	resolved, err := policy.resolved()
	if err != nil {
		return nil, err
	}
	return OpenTieredFileSink(path, resolved, tiers)
}

// AdmitAttributed is the application write path of the receiving service. A
// tiered store applies its policy and never returns a policy refusal: the
// record is in the ring whatever is persisted. Other owned stores write the
// record as WriteAttributed does.
func (s *FileSink) AdmitAttributed(r Record, e Emitter) error {
	return s.AdmitAttributedAt(r, e, time.Time{})
}

// AdmitAttributedAt is AdmitAttributed for a record of something that
// happened at, before its arrival: the service's crash record for a crash@1
// report whose time it accepted (LOG-S18). The context the store persists
// before it is the records that arrived before at. A zero at is the arrival.
func (s *FileSink) AdmitAttributedAt(r Record, e Emitter, at time.Time) error {
	return s.admitAttributedAt(r, e, at, false)
}

// AdmitInfoMilestone keeps an INFO row the receiver recognized from its bound
// writer. It uses the same redaction, accounting and disk limits as admission.
func (s *FileSink) AdmitInfoMilestone(r Record, e Emitter) error {
	return s.admitAttributedAt(r, e, time.Time{}, r.Level == LevelInfo)
}

func (s *FileSink) admitAttributedAt(r Record, e Emitter, at time.Time, milestone bool) error {
	t := s.tiered
	if t == nil {
		return s.WriteAttributed(r, e)
	}
	if !e.valid() {
		return errors.New("logging: owned attribution required")
	}
	t.qmu.Lock()
	defer t.qmu.Unlock()
	if t.admissionClosed {
		return os.ErrClosed
	}
	// Redaction comes before the ring (LOG-S19).
	rows := t.engine.admitAt(Redact(r), e, at, milestone)
	t.signalBusy()
	t.memory.Advance()
	if len(rows) > 0 {
		t.enqueueLocked(rows)
	}
	return nil
}

// Flush writes the queued batch, closes expired repeat groups and writes due
// summaries now. The store does this every BatchInterval by itself.
func (s *FileSink) Flush() error {
	if s.tiered == nil {
		return nil
	}
	return s.flushTiers(true)
}

// TierStats reports the tiered store's written bytes and per-application
// counts. Other stores report nothing.
func (s *FileSink) TierStats() TierStats {
	t := s.tiered
	if t == nil {
		return TierStats{}
	}
	s.mu.Lock()
	written := t.written
	s.mu.Unlock()
	return TierStats{Written: written, Applications: t.engine.stats()}
}

// SetKeepLevel sets the lowest level persisted for one program; nil restores
// the default. It is the person's control (design §3.2, per-app keep level).
func (s *FileSink) SetKeepLevel(program string, level *Level) {
	if s.tiered != nil {
		s.tiered.engine.setKeep(program, level)
	}
}

func (t *tieredStore) enqueueLocked(rows []tierRow) {
	t.queue = append(t.queue, rows...)
	urgent := false
	for _, row := range rows {
		t.queued += row.reserved
		urgent = urgent || row.record.Level >= LevelError+4
	}
	urgent = urgent || t.queued >= int64(t.policy.BatchBytes)
	if urgent {
		select {
		case t.wake <- struct{}{}:
		default:
		}
	}
}

func (t *tieredStore) report(err error) {
	if err != nil && t.policy.Report != nil {
		t.policy.Report(err)
	}
}

func (t *tieredStore) reportDiagnostics(reports []error) {
	for _, err := range reports {
		t.report(err)
	}
}

func (t *tieredStore) rememberDiagnosticLocked(err error) {
	if err != nil && t.policy.Report != nil {
		t.diagnostics = append(t.diagnostics, err)
	}
}

func (t *tieredStore) takeDiagnosticsLocked() []error {
	reports := t.diagnostics
	t.diagnostics = nil
	return reports
}

func (s *FileSink) unlockTieredDiagnostics() {
	t := s.tiered
	if t == nil {
		s.mu.Unlock()
		return
	}
	reports := t.takeDiagnosticsLocked()
	s.mu.Unlock()
	t.reportDiagnostics(reports)
}

func (s *FileSink) runTiers(t *tieredStore) {
	defer close(t.done)
	ticker := time.NewTicker(t.policy.BatchInterval)
	defer ticker.Stop()
	// period is the ticker's current period; zero means stopped.
	period := t.policy.BatchInterval
	set := func(next time.Duration) {
		switch {
		case next == period:
		case next == 0:
			ticker.Stop()
		default:
			ticker.Reset(next)
		}
		period = next
	}
	for {
		var tick <-chan time.Time
		if period != 0 {
			tick = ticker.C
		}
		select {
		case <-t.stop:
			return
		case <-tick:
			s.flushTiers(true) // the store reports persistence transitions outside its lock
			set(s.tiersRest())
		case <-t.busy:
			set(t.policy.BatchInterval)
		case <-t.wake:
			s.flushTiers(false)
			set(t.policy.BatchInterval)
		}
	}
}

func (s *FileSink) flushTiers(tick bool) error {
	reports, err := s.flushTierBatch(tick)
	s.tiered.reportDiagnostics(reports)
	return err
}

func (s *FileSink) flushTierBatch(tick bool) ([]error, error) {
	t := s.tiered
	// Serialize taking a batch with appending it so an explicit Flush and
	// the worker cannot persist newer queued rows before an older batch.
	s.mu.Lock()
	rows := t.takeTierBatchLocked(tick)
	var err error
	if !s.historyClosed {
		err = s.appendRowsLocked(rows)
		if tick {
			err = errors.Join(err, s.syncDueLocked(t.policy.Now()))
		}
	} else {
		for _, row := range rows {
			t.engine.settle(row.budgetProgram(), row.reserved, 0)
		}
	}
	reports := t.takeDiagnosticsLocked()
	s.mu.Unlock()
	return reports, err
}

func (t *tieredStore) takeTierBatchLocked(tick bool) []tierRow {
	var rows []tierRow
	if tick {
		rows = t.engine.tick()
	}
	t.qmu.Lock()
	queued := t.queue
	t.queue, t.queued = nil, 0
	t.qmu.Unlock()
	return append(queued, rows...)
}

func (s *FileSink) appendRowsLocked(rows []tierRow) error {
	t := s.tiered
	if len(rows) == 0 {
		return nil
	}
	lines := make([]tierLine, 0, len(rows))
	var errs []error
	for _, row := range rows {
		line, err := s.encodeTierRow(row)
		if err != nil {
			t.engine.settle(row.budgetProgram(), row.reserved, 0)
			t.rememberDiagnosticLocked(err)
			errs = append(errs, err)
			continue
		}
		lines = append(lines, tierLine{line: line, program: row.emitter.Program, reserved: row.reserved, level: row.record.Level, fromApp: true, charge: row.budgetProgram()})
	}
	return errors.Join(append(errs, s.appendTieredLocked(lines))...)
}

func (s *FileSink) encodeTierRow(row tierRow) ([]byte, error) {
	payload, err := row.record.Encode()
	if err != nil {
		return nil, err
	}
	limit := s.MaxLine
	if limit <= 0 {
		limit = DefaultMaxLine
	}
	if len(payload) > limit {
		if payload, err = s.truncated(row.record, limit); err != nil {
			return nil, err
		}
	}
	return encodeCharged(payload, row.emitter, row.charge, 65536)
}

// appendTieredLocked writes complete-row members small enough to reopen even
// when one worker drain contains more than the recoverable decoded size.
func (s *FileSink) appendTieredLocked(lines []tierLine) error {
	t, r := s.tiered, s.retention
	if len(lines) == 0 {
		return nil
	}
	// A written row leaves a sync due.
	defer t.signalBusy()
	if s.historyClosed {
		t.releaseReservations(lines)
		return tierSaveError(tierNotSaved, os.ErrClosed)
	}
	if r.keepNothing() {
		t.releaseReservations(lines)
		err := errors.Join(ErrRetentionRecord, s.collectTieredLocked(0, 0))
		t.stopSavingLocked(err, len(lines))
		return tierSaveError(tierNotSaved, err)
	}
	limit := t.gzipReadLimit()
	for i := range lines {
		lines[i].line = s.stampLocked(lines[i].line)
		if !lines[i].fromApp {
			lines[i].program, lines[i].level = rowMeta(lines[i].line)
		}
		if lines[i].charge == "" {
			lines[i].charge = lines[i].program
		}
		if int64(len(lines[i].line)) > limit {
			t.releaseReservations(lines)
			t.stopSavingLocked(ErrLineCap, len(lines))
			return tierSaveError(tierNotSaved, ErrLineCap)
		}
	}
	var maintenance error
	for len(lines) > 0 {
		var plain []byte
		end := 0
		for end < len(lines) && int64(len(lines[end].line)) <= limit-int64(len(plain)) {
			plain = append(plain, lines[end].line...)
			end++
		}
		result, err := s.appendTierMemberLocked(lines[:end], plain)
		if result != tierSaved {
			t.releaseReservations(lines)
			notSaved := len(lines)
			if result == tierMayBeSaved {
				notSaved -= end
			}
			t.stopSavingLocked(err, notSaved)
			return errors.Join(maintenance, tierSaveError(result, err))
		}
		maintenance = errors.Join(maintenance, err)
		lines = lines[end:]
	}
	return maintenance
}

func (t *tieredStore) releaseReservations(lines []tierLine) {
	for _, line := range lines {
		if line.fromApp {
			t.engine.settle(line.charge, line.reserved, 0)
		}
	}
}

func (t *tieredStore) stopSavingLocked(cause error, rows int) {
	t.unsavedRows += uint64(rows)
	if t.savingStopped && (t.unfinished.rows == 0 || t.unfinished.reported) {
		return
	}
	t.savingStopped, t.reportedUnsavedRows = true, t.unsavedRows
	t.unfinished.reported = t.unfinished.rows != 0
	t.rememberDiagnosticLocked(fmt.Errorf("logging: saving stopped, rows not saved: %d, rows that may be saved: %d: %w",
		t.unsavedRows, t.unfinished.rows, cause))
}

func (t *tieredStore) resumeSavingLocked() {
	if t.savingStopped {
		t.rememberDiagnosticLocked(fmt.Errorf("logging: saving resumed, rows not saved: %d, rows that may be saved: 0", t.unsavedRows))
		t.savingStopped, t.unsavedRows, t.reportedUnsavedRows = false, 0, 0
	}
}

func tierSaveError(result tierSaveResult, err error) error {
	if result == tierMayBeSaved {
		return fmt.Errorf("logging: rows may be saved: %w", err)
	}
	return fmt.Errorf("logging: rows not saved: %w", err)
}

func (s *FileSink) appendTierMemberLocked(lines []tierLine, plain []byte) (tierSaveResult, error) {
	t := s.tiered
	member, err := gzipMember(plain)
	if err != nil {
		return tierNotSaved, err
	}
	if err = s.collectTieredLocked(int64(len(plain)), int64(len(member))); err != nil {
		return tierNotSaved, err
	}
	if err = s.ensureActiveTieredLocked(); err != nil {
		return tierNotSaved, err
	}
	now := t.policy.Now()
	crash, failure := false, false
	for _, line := range lines {
		crash = crash || line.level >= LevelError+4
		failure = failure || line.level >= LevelError
	}
	if n, err := t.active.WriteAt(member, t.activeDisk); err != nil || n != len(member) {
		if n != len(member) {
			err = errors.Join(err, io.ErrShortWrite)
		}
		return t.discardTierMemberLocked(len(member), len(lines), false, err)
	}
	synced := crash || failure && !now.Before(t.lastSync.Add(time.Second))
	if synced {
		// A synchronous member is published only after it has synced.
		if err := t.active.Sync(); err != nil {
			t.noteSyncFailureLocked(err)
			return t.discardTierMemberLocked(len(member), len(lines), true, err)
		}
		t.lastSync, t.dirty, t.errorPending = now, false, false
	}
	t.activeDisk += int64(len(member))
	t.activePlain = append(t.activePlain, plain...)
	t.activeCut = false
	t.written += int64(len(member))
	t.resumeSavingLocked()
	share := map[string]int64{}
	for _, l := range lines {
		// A row counts on the quota of the program it is charged to.
		t.activeApps[l.charge] += int64(len(l.line))
		portion := int64(len(member)) * int64(len(l.line)) / int64(len(plain))
		if l.fromApp {
			t.engine.settle(l.charge, l.reserved, portion)
			share[l.charge] += portion
		}
	}
	if !synced {
		t.dirty = true
		t.errorPending = t.errorPending || failure
	}
	s.notifyHistoryLocked()
	for program := range share {
		err = errors.Join(err, s.enforceQuotaLocked(program))
	}
	t.rememberDiagnosticLocked(err)
	return tierSaved, err
}

func (t *tieredStore) discardTierMemberLocked(size, rows int, failedSync bool, cause error) (tierSaveResult, error) {
	t.unfinished = unfinishedTierMember{bytes: int64(size), rows: rows, mustSync: failedSync}
	if err := t.restoreTierPrefixLocked(); err != nil {
		return tierMayBeSaved, errors.Join(cause, err)
	}
	return tierNotSaved, cause
}

func (t *tieredStore) restoreTierPrefixLocked() error {
	member := &t.unfinished
	if member.rows == 0 {
		return nil
	}
	if member.changed {
		return errRetainedHistoryChanged
	}
	info, err := t.active.Stat()
	if err != nil {
		return err
	}
	if info.Size() < t.activeDisk || info.Size()-t.activeDisk > member.bytes {
		member.changed = true
		return errRetainedHistoryChanged
	}
	if info.Size() > t.activeDisk {
		member.mustSync = true
		t.activeCut = true
		cutErr := t.active.Truncate(t.activeDisk)
		info, err = t.active.Stat()
		if err != nil {
			return errors.Join(cutErr, err)
		}
		if info.Size() != t.activeDisk {
			if info.Size() < t.activeDisk || info.Size()-t.activeDisk > member.bytes {
				member.changed = true
			}
			return errors.Join(cutErr, errRetainedHistoryChanged)
		}
	}
	if member.mustSync {
		if err := t.active.Sync(); err != nil {
			t.noteSyncFailureLocked(err)
			return err
		}
	}
	if member.reported {
		t.unsavedRows += uint64(member.rows)
		t.reportedUnsavedRows = t.unsavedRows
		t.rememberDiagnosticLocked(fmt.Errorf("logging: removed unfinished member, rows not saved: %d, rows that may be saved: 0", t.unsavedRows))
	}
	t.unfinished = unfinishedTierMember{}
	return nil
}

func (t *tieredStore) noteSyncFailureLocked(err error) {
	if t.dirty && !t.syncBlocked {
		t.rememberDiagnosticLocked(fmt.Errorf("logging: rows saved since the last successful sync may be lost if the computer stops: %w", err))
	}
	t.syncBlocked = true
}

func (t *tieredStore) retainedActiveBytesLocked() int64 {
	if t.active != nil {
		if info, err := t.active.Stat(); err == nil {
			return info.Size()
		}
	}
	return t.activeDisk + t.unfinished.bytes
}

// syncDueLocked syncs a batch holding an ERROR within a second, and any other
// written batch within 30 seconds.
func (s *FileSink) syncDueLocked(now time.Time) error {
	t := s.tiered
	if !t.dirty && !t.syncBlocked && t.unfinished.rows == 0 {
		return nil
	}
	if t.unfinished.rows != 0 || t.syncBlocked || !now.Before(t.syncDueLocked()) {
		return s.syncLocked(now)
	}
	return nil
}

// syncDueLocked is when written rows that are not yet synced are synced:
// a second after the last sync when a failure row waits, otherwise
// dirtySyncEvery after it.
func (t *tieredStore) syncDueLocked() time.Time {
	if t.errorPending {
		return t.lastSync.Add(time.Second)
	}
	return t.lastSync.Add(dirtySyncEvery)
}

// dirtySyncEvery bounds how long written rows wait for their sync.
const dirtySyncEvery = 30 * time.Second

func (s *FileSink) syncLocked(now time.Time) error {
	t := s.tiered
	if t.active == nil {
		return nil
	}
	if err := t.restoreTierPrefixLocked(); err != nil {
		return err
	}
	if err := t.active.Sync(); err != nil {
		t.noteSyncFailureLocked(err)
		if !t.dirty {
			t.stopSavingLocked(err, 0)
		}
		return err
	}
	t.lastSync, t.dirty, t.errorPending, t.syncBlocked = now, false, false, false
	return nil
}

// stampLocked writes the sink instant (_oa_at) into a row, as appendEncoded.
func (s *FileSink) stampLocked(b []byte) []byte {
	if len(b) <= 1 || b[0] != '{' {
		return b
	}
	now := time.Now().UTC()
	if s.retention.now != nil {
		now = s.retention.now().UTC()
	}
	if now.Before(s.lastAt) {
		now = s.lastAt
	}
	s.lastAt = now
	instant := wire.FormatTimestamp(now)
	if bytes.HasPrefix(b, atPlaceholder) {
		b = append([]byte(nil), b...)
		copy(b[len(atKey):], instant)
		return b
	}
	stamped := make([]byte, 0, len(b)+len(atPlaceholder)+1)
	stamped = append(append(append(stamped, atKey...), instant...), '"')
	if b[1] != '}' {
		stamped = append(stamped, ',')
	}
	return append(stamped, b[1:]...)
}

func gzipMember(plain []byte) ([]byte, error) {
	var buf bytes.Buffer
	z, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
	if err != nil {
		return nil, err
	}
	if _, err = z.Write(plain); err != nil {
		return nil, err
	}
	if err = z.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// rowQuotaProgram is the program a stored row counts on for quota and
// budget: its _oa_charge, or else its emitter's program.
func rowQuotaProgram(line []byte) string {
	program, charge, _ := rowFields(line)
	if charge != "" {
		return charge
	}
	return program
}

// rowMeta reads a stored row's emitter program and level.
func rowMeta(line []byte) (string, Level) {
	program, _, level := rowFields(line)
	return program, level
}

func rowFields(line []byte) (program, charge string, level Level) {
	var row struct {
		Level   Level `json:"level"`
		Emitter *struct {
			Program string `json:"program"`
		} `json:"_oa_emitter"`
		Charge string `json:"_oa_charge"`
	}
	if json.Unmarshal(line, &row) != nil || row.Emitter == nil {
		return "", "", row.Level
	}
	return row.Emitter.Program, row.Charge, row.Level
}

func gzSegmentBase(name string) (int64, bool) {
	digits, ok := strings.CutSuffix(name, gzSegmentSuffix)
	if !ok {
		return 0, false
	}
	return segmentBase(digits + ".jsonl")
}

func indexName(base int64) string { return fmt.Sprintf("%020d%s", base, indexSuffix) }

func logIndexBase(name string) (int64, bool) {
	stem, ok := strings.CutSuffix(name, indexSuffix)
	if !ok {
		return 0, false
	}
	return segmentBase(stem + ".jsonl")
}

func logTemporaryName(name string) bool {
	stem, ok := strings.CutSuffix(name, tmpSuffix)
	if !ok {
		return false
	}
	_, index := logIndexBase(stem)
	_, segment := gzSegmentBase(stem)
	return index || segment
}

func (r *fileRetention) removeObsolete(name string) error {
	if _, index := logIndexBase(name); !index && !logTemporaryName(name) {
		return fmt.Errorf("logging: unrecognized history artifact %s", name)
	}
	info, key, err := savedLogIdentity(r.archive, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("logging: read obsolete history artifact %s: %w", name, err)
	}
	if err := removeLogArtifact(r.archive, historySegment{name: name, info: info, key: key}); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("logging: remove obsolete history artifact %s: %w", name, err)
	}
	return nil
}

// openTieredLocked lists gzip segments, repairs what an interrupted run left,
// seals a legacy active file and opens a fresh active segment.
func (s *FileSink) openTieredLocked(names []string) {
	t, r := s.tiered, s.retention
	indexes := map[int64]bool{}
	newest := int64(-1)
	for _, name := range names {
		if base, ok := gzSegmentBase(name); ok {
			newest = max(newest, base)
		} else if base, ok := segmentBase(name); ok {
			newest = max(newest, base)
		}
		switch {
		case logTemporaryName(name):
			if t.archiveWriteErr == nil {
				t.report(r.removeObsolete(name))
			}
		default:
			if base, ok := logIndexBase(name); ok {
				indexes[base] = true
			}
		}
	}
	today := t.policy.Now().UTC().Format(time.DateOnly)
	for _, name := range names {
		base, ok := gzSegmentBase(name)
		if !ok {
			continue
		}
		segment, keep, err := s.loadGzSegmentLocked(name, base, base == newest)
		if err != nil {
			segment.blocked = true
			t.report(fmt.Errorf("logging: preserved unreadable history segment %s: %w", name, err))
		}
		if !keep {
			continue
		}
		delete(indexes, base)
		r.segments = append(r.segments, segment)
		if segment.index.Day == today && segment.index.Raw > 0 {
			for program, raw := range segment.index.Apps {
				if program != "" {
					t.engine.restore(program, Emitter{Program: program}, segment.index.Disk*raw/segment.index.Raw)
				}
			}
		}
	}
	if t.archiveWriteErr == nil {
		for base := range indexes {
			t.report(r.removeObsolete(indexName(base)))
		}
	}
}

// loadGzSegmentLocked reads a segment's index, or rebuilds it: a segment an
// interrupted run was appending loses a torn final member and is sealed.
func (s *FileSink) loadGzSegmentLocked(name string, base int64, newest bool) (historySegment, bool, error) {
	r := s.retention
	info, err := r.archive.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return historySegment{}, false, nil
	}
	segment := historySegment{name: name, base: base, info: info, gz: true}
	if err != nil || !info.Mode().IsRegular() {
		return segment, true, fmt.Errorf("logging: history segment must be a regular file: %w", errors.Join(err, ErrRetentionPolicy))
	}
	observed, key, err := savedLogIdentity(r.archive, name)
	if err != nil || !sameGzipVersion(info, observed) {
		return segment, true, errors.Join(err, errRetainedHistoryChanged)
	}
	segment.info, segment.key = observed, key
	indexExists, indexErr := readRecoveryIndex(r, base)
	var index segmentIndex
	var indexFile historySegment
	if indexExists {
		var raw []byte
		raw, indexFile, indexErr = readSavedLogIndex(r, indexName(base))
		if indexErr == nil && json.Unmarshal(raw, &index) == nil && index.Version == 1 &&
			index.Disk == info.Size() && index.Raw > 0 && index.Raw <= s.tiered.gzipReadLimit() {
			segment.size, segment.index = index.Raw, index
			return segment, true, nil
		}
	}
	plain, whole, proof, err := s.readMembersLocked(segment)
	if err != nil {
		return segment, true, errors.Join(err, indexErr)
	}
	cut := whole < info.Size()
	if cut {
		if !newest || indexExists || indexErr != nil {
			return segment, true, errors.Join(io.ErrUnexpectedEOF, indexErr)
		}
		if s.tiered.archiveWriteErr != nil {
			segment.repairPending = true
			return segment, true, s.tiered.archiveWriteErr
		}
		if err = truncateIn(r, proof, whole); err != nil {
			return segment, true, err
		}
	}
	info, key, err = savedLogIdentity(r.archive, name)
	if err != nil {
		return segment, true, err
	}
	if key != segment.key || info.Size() != whole ||
		whole == segment.info.Size() && !sameGzipVersion(segment.info, info) {
		return segment, true, errRetainedHistoryChanged
	}
	segment.info = info
	if len(plain) == 0 {
		if indexExists || indexErr != nil || !newest {
			return segment, true, errors.Join(errSegmentCorrupt, indexErr)
		}
		if err = requireMissingRecoveryIndex(r, base); err != nil {
			return segment, true, err
		}
		if s.tiered.archiveWriteErr != nil {
			if info.Size() == 0 {
				return segment, false, nil
			}
			return segment, true, s.tiered.archiveWriteErr
		}
		err = removeSavedLog(r.archive, segment)
		return segment, err != nil, err
	}
	segment.newestRow = newestStoredAt(plain)
	segment.indexHeld = cut || logWriteTimeDisagrees(info.ModTime(), segment.newestRow)
	segment.index = buildIndex(plain, info.Size(), segment.retentionTime(r.now(), info))
	segment.size = segment.index.Raw
	if segment.indexHeld {
		if s.tiered.archiveWriteErr == nil && indexErr == nil && indexFile.key != "" {
			indexErr = removeLogArtifact(r.archive, indexFile)
		}
		s.tiered.rememberDiagnosticLocked(retainedIndexHeld{name: segment.name})
	} else if s.tiered.archiveWriteErr == nil && indexErr == nil {
		indexErr = s.writeIndexLocked(base, segment.index)
	}
	if indexErr != nil {
		s.tiered.rememberDiagnosticLocked(fmt.Errorf("logging: history index for %s is unavailable: %w", name, indexErr))
	}
	return segment, true, nil
}

// readSavedLogIndex keeps the identity of the regular file whose bytes were read.
func readSavedLogIndex(r *fileRetention, name string) (_ []byte, _ historySegment, err error) {
	info, key, err := savedLogIdentity(r.archive, name)
	if err != nil {
		return nil, historySegment{}, err
	}
	f, err := r.archive.Open(name)
	if err != nil {
		return nil, historySegment{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	segment := historySegment{name: name, info: info, key: key}
	current, currentKey, err := heldSegment(f)
	if err != nil || key == "" || currentKey != key || !sameGzipVersion(info, current) {
		return nil, historySegment{}, errors.Join(err, errRetainedHistoryChanged)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, historySegment{}, err
	}
	current, currentKey, err = heldSegment(f)
	if err != nil || currentKey != key || int64(len(raw)) != info.Size() || !sameGzipVersion(info, current) {
		return nil, historySegment{}, errors.Join(err, errRetainedHistoryChanged)
	}
	named, namedKey, err := savedLogIdentity(r.archive, name)
	if err != nil || namedKey != key || !sameGzipVersion(info, named) {
		return nil, historySegment{}, errors.Join(err, errRetainedHistoryChanged)
	}
	return raw, segment, nil
}

func logWriteTimeDisagrees(native, row time.Time) bool {
	const earlyTolerance, lateTolerance = 2 * time.Second, time.Minute
	return !row.IsZero() && (native.Before(row.Add(-earlyTolerance)) || native.After(row.Add(lateTolerance)))
}

func readRecoveryIndex(r *fileRetention, base int64) (bool, error) {
	info, err := r.archive.Lstat(indexName(base))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("logging: history index must be a regular file: %w", ErrRetentionPolicy)
	}
	return true, nil
}

func requireMissingRecoveryIndex(r *fileRetention, base int64) error {
	exists, err := readRecoveryIndex(r, base)
	if exists {
		return errRetainedHistoryChanged
	}
	return err
}

type gzipRecoveryProof struct {
	segment historySegment
	digest  [sha256.Size]byte
}

func sameGzipVersion(known, current os.FileInfo) bool {
	return current.Mode().IsRegular() && current.Size() == known.Size() && current.ModTime().Equal(known.ModTime())
}

func (p gzipRecoveryProof) checkFile(f *os.File) error {
	info, key, err := heldSegment(f)
	if err != nil {
		return err
	}
	if p.segment.key == "" || key != p.segment.key || !sameGzipVersion(p.segment.info, info) {
		return errRetainedHistoryChanged
	}
	return nil
}

func (p gzipRecoveryProof) checkName(r *fileRetention) error {
	info, key, err := savedLogIdentity(r.archive, p.segment.name)
	if err != nil {
		return err
	}
	if key != p.segment.key || !sameGzipVersion(p.segment.info, info) {
		return errRetainedHistoryChanged
	}
	return nil
}

func truncateIn(r *fileRetention, proof gzipRecoveryProof, size int64) (err error) {
	if err = proof.checkName(r); err != nil {
		return err
	}
	f, err := openSavedLogRecovery(r.archive, proof.segment.name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err = proof.checkFile(f); err != nil {
		return err
	}
	digest := sha256.New()
	if _, err = io.CopyN(digest, f, proof.segment.info.Size()); err != nil {
		return errors.Join(errRetainedHistoryChanged, err)
	}
	if !bytes.Equal(digest.Sum(nil), proof.digest[:]) {
		return errRetainedHistoryChanged
	}
	if err = proof.checkFile(f); err != nil {
		return err
	}
	if err = proof.checkName(r); err != nil {
		return err
	}
	if err = requireMissingRecoveryIndex(r, proof.segment.base); err != nil {
		return err
	}
	if err = requireSingleLogRepairLink(f); err != nil {
		return err
	}
	cutErr := f.Truncate(size)
	info, err := f.Stat()
	if err != nil {
		return errors.Join(cutErr, err)
	}
	if info.Size() != size {
		return errors.Join(cutErr, errRetainedHistoryChanged)
	}
	return f.Sync()
}

// readMembersLocked binds the decoded member boundary to the exact source
// version before any repair can open the same entry for writing.
func (s *FileSink) readMembersLocked(segment historySegment) (_ []byte, _ int64, _ gzipRecoveryProof, err error) {
	r := s.retention
	f, err := r.archive.Open(segment.name)
	if err != nil {
		return nil, 0, gzipRecoveryProof{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	proof := gzipRecoveryProof{segment: segment}
	if err := proof.checkFile(f); err != nil {
		return nil, 0, gzipRecoveryProof{}, err
	}
	digest := sha256.New()
	plain, whole, err := readGzipMembers(io.TeeReader(f, digest), s.tiered.gzipReadLimit())
	if err != nil {
		return nil, 0, gzipRecoveryProof{}, err
	}
	copy(proof.digest[:], digest.Sum(nil))
	if err = proof.checkFile(f); err != nil {
		return nil, 0, gzipRecoveryProof{}, err
	}
	if err = proof.checkName(r); err != nil {
		return nil, 0, gzipRecoveryProof{}, err
	}
	return plain, whole, proof, nil
}

var errGzipRecoveryLimit = errors.New("logging: gzip history exceeds the startup decode limit")

func (t *tieredStore) gzipReadLimit() int64 {
	// Leave room for the extra decoded byte that distinguishes a limit hit.
	const maxSegment = (1<<63 - 2 - MaxHistoryScanBytes) / 2
	return min(t.policy.SegmentBytes, maxSegment)*2 + MaxHistoryScanBytes
}

// readGzipMembers returns the last checksum-verified boundary at ordinary
// EOF. A short tail qualifies only when gzip reached actual EOF while still
// parsing its next member. A corrupt member or failed read invalidates repair.
func readGzipMembers(input io.Reader, limit int64) ([]byte, int64, error) {
	counted := &countingReader{r: bufio.NewReader(input)}
	prefix := []byte{0x1f, 0x8b, 8}
	var plain []byte
	var whole int64
	z := new(gzip.Reader)
	for {
		header, err := counted.r.Peek(len(prefix))
		if err != nil && err != io.EOF {
			return nil, 0, err
		}
		if !bytes.HasPrefix(prefix, header) {
			return nil, 0, gzip.ErrHeader
		}
		if err == io.EOF {
			return plain, whole, nil
		}
		counted.sourceEOF = false
		if err = z.Reset(counted); err == nil {
			z.Multistream(false)
			var member []byte
			member, err = io.ReadAll(io.LimitReader(z, limit-int64(len(plain))+1))
			if int64(len(member)) > limit-int64(len(plain)) {
				return nil, 0, errGzipRecoveryLimit
			}
			if err == nil {
				plain = append(plain, member...)
				whole = counted.n
				continue
			}
		}
		if err == io.ErrUnexpectedEOF && counted.sourceEOF {
			return plain, whole, nil
		}
		return nil, 0, err
	}
}

type countingReader struct {
	r         *bufio.Reader
	n         int64
	sourceEOF bool
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	c.sourceEOF = c.sourceEOF || err == io.EOF
	return n, err
}

func (c *countingReader) ReadByte() (byte, error) {
	b, err := c.r.ReadByte()
	if err != nil {
		c.sourceEOF = c.sourceEOF || err == io.EOF
	} else {
		c.n++
	}
	return b, err
}

func buildIndex(plain []byte, disk int64, at time.Time) segmentIndex {
	index := segmentIndex{Version: 1, Raw: int64(len(plain)), Disk: disk, Day: at.UTC().Format(time.DateOnly), Apps: map[string]int64{}}
	for len(plain) > 0 {
		if plain[0] == '\n' {
			plain = plain[1:]
			continue
		}
		end := bytes.IndexByte(plain, '\n') + 1
		if end == 0 {
			end = len(plain)
		}
		index.Apps[rowQuotaProgram(plain[:end])] += int64(end)
		plain = plain[end:]
	}
	return index
}

func (s *FileSink) writeIndexLocked(base int64, index segmentIndex) error {
	r := s.retention
	raw, err := json.Marshal(index)
	if err != nil {
		return err
	}
	tmp := indexName(base) + tmpSuffix
	if err = r.writeNewLogArtifact(tmp, raw); err != nil {
		return err
	}
	s.tiered.written += int64(len(raw))
	return r.archive.Rename(tmp, indexName(base))
}

func (r *fileRetention) writeNewLogArtifact(name string, data []byte) error {
	if !logTemporaryName(name) {
		return fmt.Errorf("logging: unrecognized temporary history artifact %s", name)
	}
	f, err := r.archive.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, key, err := heldSegment(f)
	if err != nil || key == "" {
		return errors.Join(err, errRetainedHistoryChanged, f.Close())
	}
	written, err := writeLine(f, data)
	if err = errors.Join(err, f.Close()); err != nil {
		return errors.Join(err, r.removeFailedLogArtifact(name, key, int64(written)))
	}
	return nil
}

func (r *fileRetention) removeFailedLogArtifact(name, key string, written int64) error {
	info, current, err := savedLogIdentity(r.archive, name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || key == "" || current != key || info.Size() != written {
		return errors.Join(err, errRetainedHistoryChanged)
	}
	return removeLogArtifact(r.archive, historySegment{name: name, info: info, key: key})
}

// openActiveTieredLocked starts a new active segment at the end of history.
func (s *FileSink) openActiveTieredLocked() error {
	t, r := s.tiered, s.retention
	name := fmt.Sprintf("%020d%s", r.base, gzSegmentSuffix)
	f, err := r.archive.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, key, err := heldSegment(f)
	if err != nil {
		return errors.Join(err, f.Close())
	}
	t.active, t.activeName, t.activeBase, t.activeKey = f, name, r.base, key
	t.activePlain, t.activeDisk, t.activeApps = nil, 0, map[string]int64{}
	t.activeCut = false
	t.activeStarted = r.now()
	s.f = f
	return nil
}

func (s *FileSink) ensureActiveTieredLocked() error {
	t := s.tiered
	if t.active != nil {
		return nil
	}
	if t.activeName != "" {
		return s.reopenActiveAfterFailureLocked()
	}
	return s.openActiveTieredLocked()
}

// sealActiveLocked completes the active segment with its index. The next
// append opens its file after collection, when both size and disk allow it.
func (s *FileSink) sealActiveLocked() error {
	t, r := s.tiered, s.retention
	if t.activeDisk == 0 {
		return nil
	}
	if err := s.ensureActiveTieredLocked(); err != nil {
		return err
	}
	if err := s.syncLocked(t.policy.Now()); err != nil {
		return err
	}
	info, key, err := heldSegment(s.f)
	if err != nil {
		return err
	}
	if key != t.activeKey || info.Size() != t.activeDisk {
		return errRetainedHistoryChanged
	}
	err = t.active.Close()
	t.active, s.f = nil, nil
	if err != nil {
		return err
	}
	// On Windows a written file's last-write time can settle at close.
	info, key, err = savedLogIdentity(r.archive, t.activeName)
	if err != nil || key != t.activeKey || info.Size() != t.activeDisk {
		return errors.Join(err, errRetainedHistoryChanged)
	}
	index := segmentIndex{Version: 1, Raw: int64(len(t.activePlain)), Disk: info.Size(), Day: r.now().UTC().Format(time.DateOnly), Apps: t.activeApps}
	segment := historySegment{name: t.activeName, base: t.activeBase, info: info, key: t.activeKey, size: index.Raw, gz: true, index: index, indexHeld: t.activeCut}
	if segment.indexHeld {
		segment.newestRow = newestStoredAt(t.activePlain)
		segment.index.Day = segment.retentionTime(r.now(), info).UTC().Format(time.DateOnly)
		t.rememberDiagnosticLocked(retainedIndexHeld{name: segment.name})
	} else if err = s.writeIndexLocked(t.activeBase, index); err != nil {
		// The next open rebuilds a missing index from the segment.
		t.rememberDiagnosticLocked(err)
	}
	r.segments = append(r.segments, segment)
	t.cacheSegment(t.activeKey, t.activePlain)
	r.base = t.activeBase + index.Raw
	t.activeName, t.activeKey, t.activeBase = "", "", r.base
	t.activePlain, t.activeDisk, t.activeApps = nil, 0, nil
	t.activeCut = false
	return nil
}

func (s *FileSink) reopenActiveAfterFailureLocked() error {
	t, r := s.tiered, s.retention
	f, err := r.archive.OpenFile(t.activeName, os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	info, key, err := heldSegment(f)
	if err != nil || key != t.activeKey || info.Size() != t.activeDisk {
		return errors.Join(err, errRetainedHistoryChanged, f.Close())
	}
	t.active, s.f = f, f
	return nil
}

var errDamagedLogRemovalUnsupported = errors.New("logging: damaged history removal is awaiting platform protection")

type retainedLogRemoval struct {
	name, limit string
}

type retainedIndexHeld struct{ name string }

func (e retainedIndexHeld) Error() string {
	return fmt.Sprintf("logging: will check the age of retained history segment %s from its rows at each start", e.name)
}

func (e retainedLogRemoval) Error() string {
	return fmt.Sprintf("logging: removed retained history segment %s by %s limit", e.name, e.limit)
}

func (s *FileSink) collectTieredLocked(raw, disk int64) error {
	t, r := s.tiered, s.retention
	if t.archiveWriteErr != nil {
		if err := s.retryArchivePreparationLocked(); err != nil {
			return err
		}
	}
	if r.hasPendingGzipRepair() {
		// Collect only existing bytes while the deferred source still owns its
		// reserved position. If the source is gone, check the proposed append
		// against the new roster and the same logical end.
		err := s.collectTieredPassLocked(0, 0)
		if r.hasPendingGzipRepair() {
			if r.maxUseBounded && disk > r.policy.MaxUse {
				err = errors.Join(err, ErrRetentionRecord)
			}
			return errors.Join(err, errHistoryStartupRepairPending)
		}
		if err != nil || raw == 0 && disk == 0 {
			return err
		}
	}
	return s.collectTieredPassLocked(raw, disk)
}

func (r *fileRetention) hasPendingGzipRepair() bool {
	return slices.ContainsFunc(r.segments, func(segment historySegment) bool { return segment.repairPending })
}

func (s *FileSink) collectTieredPassLocked(raw, disk int64) error {
	t, r := s.tiered, s.retention
	activeErr := t.legacyWriteErr
	if activeErr == nil {
		activeErr = t.restoreTierPrefixLocked()
	}
	if activeErr == nil && t.syncBlocked {
		activeErr = s.syncLocked(t.policy.Now())
	}
	if r.maxUseBounded && disk > r.policy.MaxUse {
		activeErr = errors.Join(activeErr, ErrRetentionRecord)
	}
	now := r.now()
	active := int64(len(t.activePlain))
	segmentLimit := min(t.policy.SegmentBytes, t.gzipReadLimit())
	old := r.maxRetentionBounded && (r.policy.MaxRetention == 0 || !t.activeStarted.Add(r.policy.MaxRetention).After(now))
	full := r.maxUseBounded && disk <= r.policy.MaxUse && t.activeDisk > r.policy.MaxUse-disk
	if activeErr == nil && active > 0 && (active > segmentLimit-raw ||
		t.activeStarted.UTC().Format("2006-01") != now.UTC().Format("2006-01") || old || full) {
		activeErr = s.sealActiveLocked()
	}
	var countErr error
	var incoming int64
	used := t.activeDisk
	if t.unfinished.rows != 0 {
		used = t.retainedActiveBytesLocked()
	}
	if activeErr == nil {
		if t.activeBase > (1<<63-1)-int64(len(t.activePlain))-raw {
			activeErr = fmt.Errorf("logging: history offset overflow")
		} else if used > (1<<63-1)-disk {
			countErr = fmt.Errorf("logging: history byte count overflow")
		} else {
			used += disk
			incoming = disk
		}
	}
	zeroSize := r.maxUseBounded && r.policy.MaxUse == 0
	var unknownSize, zeroSizeFailure error
	for i := 0; i < len(r.segments); {
		segment := &r.segments[i]
		info, err := r.archive.Lstat(segment.name)
		if errors.Is(err, os.ErrNotExist) {
			s.forgetRetainedSegmentLocked(i)
			continue
		}
		ageInfo := segment.info
		if err == nil {
			segment.observedBytes = info.Size()
			if ageInfo == nil {
				// Observing the age of a name does not authorize removal.
				ageInfo = info
			}
		}
		ageTime := segment.retentionTime(now, ageInfo)
		dueAge := r.maxRetentionBounded && (r.policy.MaxRetention == 0 ||
			!ageTime.IsZero() && !ageTime.Add(r.policy.MaxRetention).After(now))
		if dueAge || zeroSize {
			rule := "age"
			if !dueAge {
				rule = "size"
			}
			if removeErr := s.collectTieredSegmentLocked(i, rule); removeErr == nil {
				continue
			} else if zeroSize {
				zeroSizeFailure = errors.Join(zeroSizeFailure, removeErr)
			}
		}
		segment.countedBytes = 0
		if segment.info != nil {
			segment.countedBytes = segment.info.Size()
		}
		if err == nil {
			segment.countedBytes = max(segment.countedBytes, info.Size())
		} else {
			// Keep the estimate for usage, but only recorded bytes can prove an overage.
			unknownSize = errors.Join(unknownSize, err)
		}
		if used > (1<<63-1)-segment.countedBytes {
			countErr = fmt.Errorf("logging: history byte count overflow")
		} else {
			used += segment.countedBytes
		}
		i++
	}
	// A refused append adds no proposed bytes to the limit. The current
	// physical bytes, including any unfinished member, still count.
	if zeroSizeFailure != nil {
		return errors.Join(ErrRetentionRecord, activeErr, countErr, zeroSizeFailure, unknownSize)
	}
	if countErr != nil {
		return errors.Join(activeErr, countErr)
	}
	if !r.maxUseBounded {
		return activeErr
	}
	if zeroSize {
		if used > 0 || unknownSize != nil {
			return errors.Join(activeErr, ErrRetentionRecord, unknownSize)
		}
		return activeErr
	}
	return errors.Join(activeErr, s.collectTieredSizeLocked(used, incoming, unknownSize))
}

var errHistoryStartupRepairPending = errors.New("logging: startup log recovery requires reopening the retained archive")

func (s *FileSink) retryArchivePreparationLocked() error {
	t, r := s.tiered, s.retention
	err := verifyLogHistoryArchive(r.root, r.archive, r.name+".history")
	if err == nil {
		// Recheck the named lock against the handle that still owns it.
		_, held, holdErr := heldSegment(r.lock)
		_, named, nameErr := savedLogIdentity(r.archive, "writer.lock")
		if holdErr != nil || nameErr != nil || held == "" || held != named {
			err = errors.Join(holdErr, nameErr, errRetainedHistoryChanged)
		}
	}
	if err == nil {
		_, err = t.prepareArchive(r.archive)
	}
	if err != nil {
		err = fmt.Errorf("logging: prepare locked history directory: %w", err)
		if err.Error() != t.archiveWriteErr.Error() {
			t.rememberDiagnosticLocked(err)
		}
		t.archiveWriteErr = err
		return err
	}
	t.archiveWriteErr, t.prepareArchive = nil, nil
	if t.legacyPending || r.legacyHistoryPending() {
		t.legacyPending = true
		t.legacyWriteErr = errHistoryStartupRepairPending
		s.notifyHistoryLocked()
	}
	if t.legacyWriteErr != nil || r.hasPendingGzipRepair() {
		t.rememberDiagnosticLocked(fmt.Errorf("logging: retained archive protection restored: %w", errHistoryStartupRepairPending))
	} else {
		t.rememberDiagnosticLocked(errors.New("logging: retained archive protection restored"))
	}
	return nil
}

func (s *FileSink) collectTieredSizeLocked(used, incoming int64, unknownSize error) error {
	r := s.retention
	if unknownSize != nil {
		// Known completed and counted active bytes can still prove that an
		// oldest file is due. An incoming member cannot fit a total we
		// can't know, so its proposed bytes do not enter that decision.
		used -= incoming
	}
	for used > r.policy.MaxUse && len(r.segments) > 0 {
		segment := r.segments[0]
		if err := s.collectTieredSegmentLocked(0, "size"); err != nil {
			return errors.Join(ErrRetentionRecord, err, unknownSize)
		}
		used -= segment.countedBytes
	}
	if used > r.policy.MaxUse || unknownSize != nil {
		return errors.Join(ErrRetentionRecord, unknownSize)
	}
	return nil
}

func (s *FileSink) collectTieredSegmentLocked(i int, rule string) error {
	segment := s.retention.segments[i]
	if segment.gz && runtime.GOOS != "windows" && !segment.blocked {
		// Damaged removal waits for the private-folder work on these platforms.
		s.tiered.dropCached(segment.key)
		_, closeContent, err := s.contentLocked(segment, false)
		if err != nil && !errors.Is(err, errSegmentUnreadable) {
			return err
		}
		if err == nil {
			if err = closeContent(); err != nil {
				return err
			}
		}
	}
	err := s.removeRetainedSegmentLocked(i)
	if err == nil {
		s.tiered.rememberDiagnosticLocked(retainedLogRemoval{name: segment.name, limit: rule})
		return nil
	}
	if errors.Is(err, os.ErrNotExist) {
		if _, readErr := s.retention.archive.Lstat(segment.name); errors.Is(readErr, os.ErrNotExist) {
			s.forgetRetainedSegmentLocked(i)
			return nil
		}
	}
	if segment.gz && errors.Is(err, errRetainedHistoryChanged) {
		s.blockGzipSegmentLocked(segment, err)
	}
	current := &s.retention.segments[i]
	if current.removeError != err.Error() {
		current.removeError = err.Error()
		s.tiered.rememberDiagnosticLocked(fmt.Errorf("logging: %s limit could not remove %s: %w", rule, segment.name, err))
	}
	return err
}

// keptLocked is the retained on-disk bytes of every program counting on
// program's budget key (budgetKey): the program, or all boxes of one app.
func (s *FileSink) keptLocked(program string) int64 {
	t, r := s.tiered, s.retention
	key := budgetKey(program)
	var kept int64
	for _, segment := range r.segments {
		if segment.gz && !segment.blocked && segment.index.Raw > 0 {
			for p, n := range segment.index.Apps {
				if budgetKey(p) == key {
					kept += segment.info.Size() * n / segment.index.Raw
				}
			}
		}
	}
	if len(t.activePlain) > 0 {
		for p, n := range t.activeApps {
			if budgetKey(p) == key {
				kept += t.activeDisk * n / int64(len(t.activePlain))
			}
		}
	}
	return kept
}

// quotaProgramIn is a program of segment i counting on key, with rows to
// remove, the first by name; "" when none is left.
func (s *FileSink) quotaProgramIn(i int, key string) string {
	var out []string
	for p, n := range s.retention.segments[i].index.Apps {
		if n > 0 && budgetKey(p) == key {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	if len(out) == 0 {
		return ""
	}
	return out[0]
}

// enforceQuotaLocked removes a program's own oldest rows, a sealed segment at
// a time, until it is within its quota. Other programs' rows stay. While the
// program is still over, its records stay in memory.
func (s *FileSink) enforceQuotaLocked(program string) error {
	t, r := s.tiered, s.retention
	var err error
	// The boxes of one app share its quota: their oldest rows go first,
	// whichever box wrote them.
	key := budgetKey(program)
	if s.keptLocked(program) > t.policy.ApplicationQuota {
		// A sidecar can name application rows in a damaged stream. Confirm
		// the candidate contributions before they can evict healthy rows.
		for i, segment := range r.segments {
			if !segment.gz || segment.blocked || s.quotaProgramIn(i, key) == "" {
				continue
			}
			_, closeContent, err := s.contentLocked(segment, false)
			if errors.Is(err, errSegmentUnreadable) {
				continue
			}
			if err != nil {
				return err
			}
			if err := closeContent(); err != nil {
				return err
			}
		}
	}
	for i := 0; i < len(r.segments) && s.keptLocked(program) > t.policy.ApplicationQuota; {
		segment := r.segments[i]
		owner := s.quotaProgramIn(i, key)
		if !segment.gz || segment.blocked || owner == "" {
			i++
			continue
		}
		removed, cerr := s.compactLocked(i, owner)
		if cerr != nil {
			if errors.Is(cerr, errSegmentUnreadable) {
				i++
				continue
			}
			err = cerr
			break
		}
		// A segment left with no row of the key, or one compaction could not
		// shrink, is done.
		if next := s.quotaProgramIn(i, key); !removed && (next == "" || next == owner) {
			i++
		}
	}
	t.engine.setOverQuota(program, s.keptLocked(program) > t.policy.ApplicationQuota)
	return err
}

// compactLocked rewrites sealed segment i without program's rows. The
// oldest segment left with no rows is removed. It reports whether segment i
// was removed.
func (s *FileSink) compactLocked(i int, program string) (bool, error) {
	t, r := s.tiered, s.retention
	segment := r.segments[i]
	content, closeContent, err := s.contentLocked(segment, false)
	if err != nil {
		return false, err
	}
	plain := make([]byte, segment.size)
	read, readErr := content.ReadAt(plain, 0)
	if read != len(plain) {
		readErr = errors.Join(errSegmentCorrupt, io.ErrUnexpectedEOF, readErr)
	} else if readErr == io.EOF {
		// ReaderAt permits EOF with a full read ending at the file boundary.
		readErr = nil
	}
	if err = errors.Join(readErr, closeContent()); err != nil {
		return false, err
	}
	// Removed rows become newline runs of their length: every other row
	// keeps its position, and a cursor anywhere in the segment stays valid.
	kept := plain
	removed, remaining := false, false
	for at := 0; at < len(kept); {
		if kept[at] == '\n' {
			at++
			continue
		}
		end := bytes.IndexByte(kept[at:], '\n') + 1
		if end == 0 {
			end = len(kept) - at
		}
		if rowQuotaProgram(kept[at:at+end]) == program {
			for j := at; j < at+end; j++ {
				kept[j] = '\n'
			}
			removed = true
		} else {
			remaining = true
		}
		at += end
	}
	if !removed {
		return false, nil
	}
	if !remaining && i == 0 {
		if err := s.removeRetainedSegmentLocked(i); err != nil {
			return false, err
		}
		t.rememberDiagnosticLocked(retainedLogRemoval{name: segment.name, limit: "application quota"})
		return true, nil
	}
	if segment.indexHeld {
		// A sidecar left when its removal failed cannot describe a replacement.
		if err := requireMissingRecoveryIndex(r, segment.base); err != nil {
			return false, err
		}
	}
	member, err := gzipMember(kept)
	if err != nil {
		return false, err
	}
	tmp := segment.name + tmpSuffix
	if err = r.writeNewLogArtifact(tmp, member); err != nil {
		return false, err
	}
	t.written += int64(len(member))
	t.engine.settle(program, 0, int64(len(member)))
	written, err := r.archive.Lstat(tmp)
	if err != nil {
		return false, err
	}
	index := buildIndex(kept, written.Size(), segment.info.ModTime())
	index.Day = segment.index.Day
	if segment.indexHeld {
		if err := requireMissingRecoveryIndex(r, segment.base); err != nil {
			return false, err
		}
	} else if err = s.writeIndexLocked(segment.base, index); err != nil {
		return false, err
	}
	if err = r.archive.Rename(tmp, segment.name); err != nil {
		return false, err
	}
	info, err := r.archive.Lstat(segment.name)
	if err != nil {
		return false, err
	}
	key, err := entryKey(r.archive, segment.name)
	if err != nil {
		return false, err
	}
	t.dropCached(segment.key)
	replacement := historySegment{name: segment.name, base: segment.base, info: info, key: key, size: index.Raw, gz: true, index: index, indexHeld: segment.indexHeld}
	if replacement.indexHeld {
		replacement.newestRow = newestStoredAt(kept)
		replacement.index.Day = replacement.retentionTime(r.now(), info).UTC().Format(time.DateOnly)
	}
	r.segments[i] = replacement
	t.cacheSegment(key, kept)
	s.notifyHistoryLocked()
	return false, nil
}

func (t *tieredStore) cacheSegment(key string, data []byte) {
	t.dropCached(key)
	t.cache = append(t.cache, cachedSegment{key, data})
	if len(t.cache) > 2 {
		t.cache = t.cache[len(t.cache)-2:]
	}
}

func (t *tieredStore) cached(key string) ([]byte, bool) {
	for _, c := range t.cache {
		if c.key == key {
			return c.data, true
		}
	}
	return nil, false
}

func (t *tieredStore) dropCached(key string) {
	for i, c := range t.cache {
		if c.key == key {
			t.cache = append(t.cache[:i], t.cache[i+1:]...)
			return
		}
	}
}

// contentLocked opens a segment's uncompressed content for positioned reads.
// A segment replaced or rewritten since the listing is errSegmentGap.
func (s *FileSink) contentLocked(segment historySegment, active bool) (io.ReaderAt, func() error, error) {
	if s.tiered != nil && active {
		return bytes.NewReader(s.tiered.activePlain), func() error { return nil }, nil
	}
	if segment.blocked {
		return nil, nil, errSegmentUnreadable
	}
	fail := func(err error) (io.ReaderAt, func() error, error) {
		if segment.gz {
			err = s.blockGzipSegmentLocked(segment, err)
		}
		return nil, nil, err
	}
	if segment.gz && segment.size > s.tiered.gzipReadLimit() {
		return fail(errGzipRecoveryLimit)
	}
	f, err := s.openHistorySegmentLocked(segment, active)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			err = errors.Join(errSegmentGap, err)
		}
		return fail(err)
	}
	info, err := f.Stat()
	if err != nil {
		return fail(errors.Join(err, f.Close()))
	}
	if !info.Mode().IsRegular() || !segment.heldBy(f) || s.retention != nil && info.Size() != segment.info.Size() || segment.gz && !info.ModTime().Equal(segment.info.ModTime()) {
		return fail(errors.Join(errSegmentGap, f.Close()))
	}
	if !segment.gz {
		return f, f.Close, nil
	}
	data, ok := s.tiered.cached(segment.key)
	if !ok {
		data, err = io.ReadAll(io.LimitReader(gzipStream(f), segment.size+1))
		if err == nil && int64(len(data)) != segment.size {
			err = fmt.Errorf("logging: segment %s does not hold its indexed %d decoded bytes", segment.name, segment.size)
		}
		if err != nil {
			return fail(errors.Join(err, f.Close()))
		}
	}
	if err := f.Close(); err != nil {
		return fail(err)
	}
	if !ok {
		s.tiered.cacheSegment(segment.key, data)
	}
	return bytes.NewReader(data), func() error { return nil }, nil
}

var errSegmentCorrupt = errors.New("logging: history segment corrupt")
var errSegmentUnreadable = fmt.Errorf("%w: unreadable gzip history", errSegmentGap)

func (s *FileSink) blockGzipSegmentLocked(segment historySegment, cause error) error {
	for i := range s.retention.segments {
		current := &s.retention.segments[i]
		if current.name == segment.name && !current.blocked {
			current.blocked = true
			s.tiered.dropCached(current.key)
			s.tiered.rememberDiagnosticLocked(fmt.Errorf("logging: preserved unreadable history segment %s: %w", segment.name, cause))
			break
		}
	}
	return errors.Join(errSegmentUnreadable, cause)
}

// blankRun counts the newlines at local, at most limit bytes.
func blankRun(content io.ReaderAt, local, limit int64) int64 {
	var n int64
	buf := make([]byte, 4096)
	for n < limit {
		chunk := buf[:min(int64(len(buf)), limit-n)]
		read, _ := content.ReadAt(chunk, local+n)
		for i := 0; i < read; i++ {
			if chunk[i] != '\n' {
				return n + int64(i)
			}
		}
		if read < len(chunk) {
			return n + int64(read)
		}
		n += int64(read)
	}
	return n
}

func gzipStream(f io.Reader) io.Reader {
	z, err := gzip.NewReader(bufio.NewReader(f))
	if err != nil {
		return errReader{err}
	}
	return z
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

func (s *FileSink) closeTiers() []error {
	t := s.tiered
	var reports []error
	t.stopOnce.Do(func() {
		close(t.stop)
		<-t.done
		s.mu.Lock()
		t.qmu.Lock()
		t.admissionClosed = true
		t.qmu.Unlock()
		t.memory.Fail(os.ErrClosed)
		rows := append(t.takeTierBatchLocked(true), t.engine.drain()...)
		if !s.historyClosed {
			s.appendRowsLocked(rows)
			if t.dirty || t.syncBlocked || t.unfinished.rows != 0 {
				s.syncLocked(t.policy.Now())
			}
			if t.unsavedRows != t.reportedUnsavedRows || t.unfinished.rows != 0 {
				t.rememberDiagnosticLocked(fmt.Errorf("logging: saving stopped at close, rows not saved: %d, rows that may be saved: %d",
					t.unsavedRows, t.unfinished.rows))
			}
			s.historyClosed = true
			s.historyGate.Fail(os.ErrClosed)
		}
		reports = t.takeDiagnosticsLocked()
		s.mu.Unlock()
	})
	return reports
}

// drain writes every open repeat group's count, at shutdown.
func (e *tierEngine) drain() []tierRow {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []tierRow
	for _, a := range e.apps {
		for _, g := range a.groups {
			if g.count > 0 {
				out = append(out, e.repeatRowLocked(a, g))
			}
		}
	}
	return out
}
