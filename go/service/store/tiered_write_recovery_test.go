package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

type failingTierWriter struct {
	*os.File
	partial, refuseCut, claimCut, refuseSync bool
	refuseStat, cutThenError                 bool
	writeFault                               func([]byte, int64) (int, error)
	syncFault                                func() error
	writes                                   int
}

func (w *failingTierWriter) WriteAt(p []byte, at int64) (int, error) {
	w.writes++
	if w.writeFault != nil {
		return w.writeFault(p, at)
	}
	if !w.partial {
		return w.File.WriteAt(p, at)
	}
	w.partial = false
	n, err := w.File.WriteAt(p[:len(p)/2], at)
	return n, errors.Join(err, syscall.ENOSPC)
}

func (w *failingTierWriter) Truncate(size int64) error {
	if w.cutThenError {
		return errors.Join(w.File.Truncate(size), syscall.ENOSPC)
	}
	if w.refuseCut {
		return syscall.ENOSPC
	}
	if w.claimCut {
		return nil
	}
	return w.File.Truncate(size)
}

func (w *failingTierWriter) Sync() error {
	if w.syncFault != nil {
		return w.syncFault()
	}
	if w.refuseSync {
		return syscall.ENOSPC
	}
	return w.File.Sync()
}

func (w *failingTierWriter) Stat() (os.FileInfo, error) {
	if w.refuseStat {
		return nil, syscall.ENOSPC
	}
	return w.File.Stat()
}

func TestDamagedLogLimitsWaitForVerifiedTailRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	var reports []string
	s, clock := openTiered(t, path, 1<<20, TierPolicy{
		BatchBytes: 1 << 20,
		Report:     func(err error) { reports = append(reports, err.Error()) },
	})
	if err := s.Write(tierRecord(LevelWarn, "already saved")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	old, err := os.ReadFile(s.f.Name())
	writer := &failingTierWriter{File: s.f, partial: true, refuseCut: true}
	s.tiered.active = writer
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	before := s.TierStats().Written
	app := tierEmitter(t, "app")
	for _, msg := range []string{"refused queued row one", "refused queued row two"} {
		if err := s.AdmitAttributed(tierRecord(LevelWarn, msg), app); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Flush(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("partial queued write: %v", err)
	}
	if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "already saved" {
		t.Fatalf("retained rows while the cut is blocked: %+v", rows)
	}
	if memory := s.ReadMemory(MemoryQuery{Limit: 16}); len(memory.Records) != 2 {
		t.Fatalf("refused application rows left the memory ring: %+v", memory)
	}
	s.tiered.engine.mu.Lock()
	pending := s.tiered.engine.apps[app.Program].pending
	s.tiered.engine.mu.Unlock()
	if pending != 0 {
		t.Fatalf("refused rows kept %d reserved bytes", pending)
	}
	s.mu.Lock()
	writer.refuseCut, writer.claimCut = false, true
	s.mu.Unlock()
	clock.Add(35 * 24 * time.Hour) // a new write would ordinarily rotate the file
	if err := s.Write(tierRecord(LevelWarn, "refused runtime row")); !errors.Is(err, errRetainedHistoryChanged) {
		t.Fatalf("write after a reported cut left the wrong size: %v", err)
	}
	s.mu.Lock()
	writes := writer.writes
	writer.claimCut = false
	s.mu.Unlock()
	if writes != 1 || s.TierStats().Written != before {
		t.Fatalf("unverified cut allowed another write or charged refused rows: writes=%d", writes)
	}
	if len(reports) != 1 || !strings.Contains(reports[0], "saving stopped, rows not saved: 0, rows that may be saved: 2") {
		t.Fatalf("saving interruption diagnostics: %v", reports)
	}
	if err := s.Collect(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(writer.Name()); err != nil || !bytes.Equal(got, old) {
		t.Fatalf("recovered prefix changed: got %d bytes, want %d, %v", len(got), len(old), err)
	}
	if err := s.Write(tierRecord(LevelWarn, "saved after verified cut")); err != nil {
		t.Fatal(err)
	}
	const heldIndexReport = "logging: will check the age of retained history segment " +
		"00000000000000000000.jsonl.gz from its rows at each start"
	if len(reports) != 4 || !strings.Contains(reports[1], "removed unfinished member, rows not saved: 3, rows that may be saved: 0") ||
		reports[2] != heldIndexReport || !strings.Contains(reports[3], "saving resumed, rows not saved: 3, rows that may be saved: 0") {
		t.Fatalf("saving recovery diagnostics: %v", reports)
	}
	if rows := allRows(t, s); len(rows) != 2 || rows[0].Record.Msg != "already saved" ||
		rows[1].Record.Msg != "saved after verified cut" {
		t.Fatalf("resume replayed a refused row or lost saved rows: %+v", rows)
	}
}

func TestDamagedLogLimitsPreserveSavedRowsWhenSyncFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	var reports []string
	s, clock := openTiered(t, path, 1<<20, TierPolicy{
		Report: func(err error) { reports = append(reports, err.Error()) },
	})
	if err := s.Write(tierRecord(LevelWarn, "saved before failed sync")); err != nil {
		t.Fatal(err)
	}
	before := s.TierStats().Written
	s.mu.Lock()
	writer := &failingTierWriter{File: s.f, refuseSync: true}
	s.tiered.active = writer
	s.mu.Unlock()
	clock.Add(time.Second)
	if err := s.Write(tierRecord(LevelError, "sync-required row")); !errors.Is(err, syscall.ENOSPC) ||
		!strings.Contains(err.Error(), "rows may be saved") {
		t.Fatalf("failed synchronous member: %v", err)
	}
	if s.TierStats().Written != before {
		t.Fatal("the failed synchronous member was charged as saved")
	}
	if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "saved before failed sync" {
		t.Fatalf("saved rows while sync is blocked: %+v", rows)
	}
	s.mu.Lock()
	writer.refuseSync = false
	s.mu.Unlock()
	if err := s.Write(tierRecord(LevelWarn, "saved after syncing the prefix")); err != nil {
		t.Fatal(err)
	}
	if rows := allRows(t, s); len(rows) != 2 || rows[1].Record.Msg != "saved after syncing the prefix" {
		t.Fatalf("resume replayed the failed synchronous member: %+v", rows)
	}
	if len(reports) != 4 ||
		!strings.Contains(reports[0], "rows saved since the last successful sync may be lost") ||
		!strings.Contains(reports[1], "saving stopped, rows not saved: 0, rows that may be saved: 1") ||
		!strings.Contains(reports[2], "removed unfinished member, rows not saved: 1, rows that may be saved: 0") ||
		!strings.Contains(reports[3], "saving resumed, rows not saved: 1, rows that may be saved: 0") {
		t.Fatalf("sync interruption diagnostics: %v", reports)
	}
}

func TestFailedWriteChecksActualTail(t *testing.T) {
	for _, mode := range []string{"zero with bytes", "part with fewer bytes", "all with bytes", "no bytes", "too long", "too short"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
			if err := s.Write(tierRecord(LevelWarn, "already saved")); err != nil {
				t.Fatal(err)
			}
			tailChanged := mode == "too long" || mode == "too short"
			s.mu.Lock()
			writer := &failingTierWriter{File: s.f}
			writer.writeFault = func(p []byte, at int64) (int, error) {
				switch mode {
				case "zero with bytes":
					_, err := writer.File.WriteAt(p[:len(p)/2], at)
					return 0, errors.Join(err, syscall.ENOSPC)
				case "part with fewer bytes":
					_, err := writer.File.WriteAt(p[:len(p)/4], at)
					return len(p) / 2, errors.Join(err, syscall.ENOSPC)
				case "all with bytes":
					n, err := writer.File.WriteAt(p, at)
					return n, errors.Join(err, syscall.ENOSPC)
				case "too long":
					_, err := writer.File.WriteAt(append(bytes.Clone(p), 0), at)
					return 0, errors.Join(err, syscall.ENOSPC)
				case "too short":
					return 0, errors.Join(writer.File.Truncate(at-1), syscall.ENOSPC)
				default:
					return 0, syscall.ENOSPC
				}
			}
			prefix, readErr := os.ReadFile(s.f.Name())
			s.tiered.active = writer
			s.mu.Unlock()
			if readErr != nil {
				t.Fatal(readErr)
			}
			err := s.Write(tierRecord(LevelWarn, "one attempted row"))
			want := "rows not saved"
			if tailChanged {
				want = "rows may be saved"
			}
			if !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), want) {
				t.Fatalf("write outcome: %v", err)
			}
			got, err := os.ReadFile(writer.Name())
			if err != nil {
				t.Fatal(err)
			}
			if !tailChanged {
				if !bytes.Equal(got, prefix) {
					t.Fatal("the cut failed to preserve the saved prefix")
				}
				return
			}
			if err := s.Collect(); !errors.Is(err, errRetainedHistoryChanged) {
				t.Fatalf("changed file did not keep append stopped: %v", err)
			}
			if after, err := os.ReadFile(writer.Name()); err != nil || !bytes.Equal(got, after) {
				t.Fatalf("collection cut a file outside the attempted tail: %v", err)
			}
		})
	}
}

func TestUncertainMemberMayReturnAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	var reports []string
	s, clock := openTiered(t, path, 1<<20, TierPolicy{
		BatchBytes: 1 << 20,
		Report:     func(err error) { reports = append(reports, err.Error()) },
	})
	if err := s.Write(tierRecord(LevelWarn, "saved first")); err != nil {
		t.Fatal(err)
	}
	last, err := s.ScanApplicationHistory("")
	if err != nil || len(last.Rows) != 1 {
		t.Fatalf("saved first row: %+v, %v", last, err)
	}
	written := s.TierStats().Written
	s.mu.Lock()
	writer := &failingTierWriter{File: s.f, refuseCut: true, refuseSync: true}
	s.tiered.active = writer
	s.mu.Unlock()
	clock.Add(time.Second)
	app := tierEmitter(t, "app")
	if err := s.AdmitAttributed(tierRecord(LevelError, "may return after restart"), app); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "rows may be saved") {
		t.Fatalf("uncertain batch result: %v", err)
	}
	page, err := s.ScanApplicationHistory(last.Next)
	if err != nil || page.Outcome != wire.PageOutcomePage || !page.AtEnd || len(page.Rows) != 0 || page.Next != last.Next {
		t.Fatalf("uncertain member took a saved position: %+v, %v", page, err)
	}
	if memory := s.ReadMemory(MemoryQuery{Limit: 16}); len(memory.Records) != 1 {
		t.Fatalf("admitted row left the full memory ring: %+v", memory)
	}
	if memory := s.ReadMemory(MemoryQuery{Limit: 16, MemoryOnly: true}); len(memory.Records) != 0 {
		t.Fatalf("admission-based memory selection changed: %+v", memory)
	}
	if got := s.TierStats().Written; got != written {
		t.Fatalf("counted %d uncertain bytes as saved", got-written)
	}
	physical, err := writer.File.Stat()
	if err != nil {
		t.Fatal(err)
	}
	usage, err := s.Usage()
	if err != nil || usage.Usage == nil || usage.Usage.RetainedBytes != physical.Size() || physical.Size() <= written {
		t.Fatalf("physical usage with an uncertain member: %+v, %v", usage, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(reports, "\n"), "saving stopped at close, rows not saved: 0, rows that may be saved: 1") {
		t.Fatalf("shutdown lost the uncertainty: %v", reports)
	}
	again, _ := openTiered(t, path, 1<<20, TierPolicy{})
	if stale, err := again.ScanApplicationHistory(last.Next); err != nil || stale.Outcome != wire.PageOutcomeGap {
		t.Fatalf("old cursor crossed restart: %+v, %v", stale, err)
	}
	if err := again.Write(tierRecord(LevelWarn, "saved after restart")); err != nil {
		t.Fatal(err)
	}
	if rows := allRows(t, again); len(rows) != 3 || rows[0].Record.Msg != "saved first" ||
		rows[1].Record.Msg != "may return after restart" || rows[2].Record.Msg != "saved after restart" {
		t.Fatalf("ordinary whole member did not return in file order: %+v", rows)
	}
}

func TestUncertainMemberNeedsConfirmedCut(t *testing.T) {
	for _, mode := range []string{"cut refused", "cut did not happen", "cut returned error after effect", "cut sync refused"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			var reports []string
			s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(err error) {
				reports = append(reports, err.Error())
			}})
			if err := s.Write(tierRecord(LevelWarn, "already saved")); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			writer := &failingTierWriter{
				File: s.f, partial: true, refuseCut: mode == "cut refused", claimCut: mode == "cut did not happen",
				cutThenError: mode == "cut returned error after effect", refuseSync: mode == "cut sync refused",
			}
			s.tiered.active = writer
			s.mu.Unlock()
			want := "rows may be saved"
			if writer.cutThenError {
				want = "rows not saved"
			}
			if err := s.Write(tierRecord(LevelWarn, "one failed member")); !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), want) {
				t.Fatalf("member outcome: %v", err)
			}
			if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "already saved" {
				t.Fatalf("refused member entered readable history: %+v", rows)
			}
			s.mu.Lock()
			writer.refuseCut, writer.claimCut, writer.refuseSync, writer.cutThenError = false, false, false, false
			s.mu.Unlock()
			if err := s.Collect(); err != nil {
				t.Fatal(err)
			}
			if err := s.Write(tierRecord(LevelWarn, "saved at the next position")); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(strings.Join(reports, "\n"), "saving resumed, rows not saved: 1, rows that may be saved: 0") {
				t.Fatalf("verified cut did not settle the refused row: %v", reports)
			}
			again, _ := openTiered(t, path, 1<<20, TierPolicy{})
			if rows := allRows(t, again); len(rows) != 2 || rows[1].Record.Msg != "saved at the next position" {
				t.Fatalf("confirmed cut did not survive process-style reopen: %+v", rows)
			}
		})
	}
}

func TestUsageCountsUncertainMember(t *testing.T) {
	for _, haveSavedRow := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "records")
		s, _ := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
		if haveSavedRow {
			if err := s.Write(tierRecord(LevelWarn, "already saved")); err != nil {
				t.Fatal(err)
			}
		}
		s.mu.Lock()
		writer := &failingTierWriter{File: s.f, partial: true, refuseCut: true}
		s.tiered.active = writer
		s.mu.Unlock()
		if err := s.Write(tierRecord(LevelWarn, "uncertain partial member")); !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("could not stage the uncertain member: %v", err)
		}
		physical, err := writer.File.Stat()
		if err != nil {
			t.Fatal(err)
		}
		usage, err := s.Usage()
		if !haveSavedRow {
			if err != nil || usage.Outcome != wire.HistoryUsageOutcomeUnavailable || usage.Usage != nil {
				t.Fatalf("bytes without readable rows produced available usage: %+v, %v", usage, err)
			}
			continue
		}
		if err != nil || usage.Usage == nil || usage.Usage.RetainedBytes != physical.Size() {
			t.Fatalf("open Usage did not count the physical tail: %+v, %v", usage, err)
		}
		s.mu.Lock()
		writer.refuseStat = true
		upperBound := s.tiered.activeDisk + s.tiered.unfinished.bytes
		s.mu.Unlock()
		usage, err = s.Usage()
		if err != nil || usage.Usage == nil || usage.Usage.RetainedBytes != upperBound || upperBound <= physical.Size() {
			t.Fatalf("failed stat did not count the whole attempted member: %+v, %v", usage, err)
		}
	}
}

func TestFailedSyncNeverProvesEarlierRowsDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records")
	var reports []string
	s, clock := openTiered(t, path, 1<<20, TierPolicy{Report: func(err error) {
		reports = append(reports, err.Error())
	}})
	if err := s.Write(tierRecord(LevelWarn, "already in saved history")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	writer := &failingTierWriter{File: s.f, refuseSync: true}
	s.tiered.active = writer
	s.mu.Unlock()
	clock.Add(31 * time.Second)
	if err := s.Flush(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("failed async sync result: %v", err)
	}
	if rows := allRows(t, s); len(rows) != 1 || rows[0].Record.Msg != "already in saved history" {
		t.Fatalf("failed async sync hid previously saved rows: %+v", rows)
	}
	if err := s.Collect(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("collection did not retry the pending sync: %v", err)
	}
	s.mu.Lock()
	writer.refuseSync = false
	s.mu.Unlock()
	if err := s.Collect(); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	blocked := s.tiered.syncBlocked
	s.mu.Unlock()
	if blocked {
		t.Fatal("successful collection did not settle the pending sync")
	}
	if len(reports) != 1 || !strings.Contains(reports[0], "rows saved since the last successful sync may be lost") {
		t.Fatalf("a successful retry reversed or omitted the durability caution: %v", reports)
	}
}

func TestUncertainMemberShutdownSealsBeforeFinalCut(t *testing.T) {
	wait := t.Context()
	if deadline, ok := t.Deadline(); ok {
		// Leave time after a failed assertion to release and join the fixture.
		var cancel context.CancelFunc
		wait, cancel = context.WithDeadline(wait, deadline.Add(-time.Until(deadline)/20))
		defer cancel()
	}
	path := filepath.Join(t.TempDir(), "records")
	s, clock := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
	if err := s.Write(tierRecord(LevelWarn, "already saved")); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	writer := &failingTierWriter{File: s.f, refuseCut: true, refuseSync: true}
	s.tiered.active = writer
	s.mu.Unlock()
	clock.Add(time.Second)
	if err := s.Write(tierRecord(LevelError, "uncertain member")); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("could not stage the uncertain member: %v", err)
	}
	app := tierEmitter(t, "closing-app")
	syncEntered, allowSync := make(chan struct{}), make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(allowSync) }) }
	defer release()
	s.mu.Lock()
	writer.refuseCut, writer.refuseSync = false, false
	writer.syncFault = func() error {
		enteredOnce.Do(func() { close(syncEntered) })
		<-allowSync
		return writer.File.Sync()
	}
	s.mu.Unlock()
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case <-syncEntered:
	case <-wait.Done():
		t.Fatal("shutdown did not retry confirmation of the cut")
	}
	admitted, wrote := make(chan error, 1), make(chan error, 1)
	go func() { admitted <- s.AdmitAttributed(tierRecord(LevelWarn, "late queued row"), app) }()
	go func() { wrote <- s.Write(tierRecord(LevelWarn, "late runtime row")) }()
	select {
	case err := <-admitted:
		if !errors.Is(err, os.ErrClosed) {
			t.Errorf("shutdown admitted a new queued row: %v", err)
		}
	case <-wait.Done():
		t.Error("queued admission waited for I/O after shutdown was sealed")
	}
	release()
	for _, pending := range []struct {
		name string
		done <-chan error
		want error
	}{{"runtime writer", wrote, os.ErrClosed}, {"shutdown", closed, nil}} {
		select {
		case err := <-pending.done:
			if !errors.Is(err, pending.want) {
				t.Errorf("%s returned %v, want %v", pending.name, err, pending.want)
			}
		case <-wait.Done():
			t.Errorf("%s did not terminate", pending.name)
		}
	}
	reopened, _ := openTiered(t, path, 1<<20, TierPolicy{})
	if rows := allRows(t, reopened); len(rows) != 1 || rows[0].Record.Msg != "already saved" {
		t.Fatalf("shutdown admitted late rows or retained the confirmed cut: %+v", rows)
	}
}

func TestUncertainMemberBatchCounts(t *testing.T) {
	for _, failed := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("member_%d", failed), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			var reports []string
			s, clock := openTiered(t, path, 64<<20, TierPolicy{
				SegmentBytes: 4096,
				BatchBytes:   4 << 20,
				Report:       func(err error) { reports = append(reports, err.Error()) },
			})
			s.MaxLine = 64 << 10
			app := tierEmitter(t, "batch-app")
			const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
			const rowCount = 48
			for i := range rowCount {
				msg := strings.Repeat(string(alphabet[i]), 60<<10)
				if err := s.AdmitAttributed(tierRecord(LevelWarn, msg), app); err != nil {
					t.Fatal(err)
				}
			}
			s.tiered.qmu.Lock()
			batch := slices.Clone(s.tiered.queue)
			s.tiered.qmu.Unlock()
			if len(batch) != rowCount {
				t.Fatalf("admitted %d of %d queued rows", len(batch), rowCount)
			}
			groups := []int{0}
			var used int64
			for _, row := range batch {
				line, err := s.encodeTierRow(row)
				if err != nil {
					t.Fatal(err)
				}
				bytes := int64(len(line))
				if used+bytes > s.tiered.gzipReadLimit() {
					groups = append(groups, 0)
					used = 0
				}
				groups[len(groups)-1]++
				used += bytes
			}
			if len(groups) != 3 {
				t.Fatalf("fixture produced member groups %v", groups)
			}
			var members int
			s.mu.Lock()
			// The tiered member clock is read after each new writer opens.
			// Wrap that test-owned descriptor under the store mutex.
			s.tiered.policy.Now = func() time.Time {
				if f, ok := s.tiered.active.(*os.File); ok {
					w := &failingTierWriter{File: f, refuseCut: true}
					w.writeFault = func(p []byte, at int64) (int, error) {
						members++
						if members == failed {
							n, err := f.WriteAt(p[:len(p)/2], at)
							return n, errors.Join(err, syscall.ENOSPC)
						}
						return f.WriteAt(p, at)
					}
					s.tiered.active = w
				}
				return clock.Now()
			}
			s.mu.Unlock()
			if err := s.Flush(); !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "rows may be saved") {
				t.Fatalf("batch outcome: %v", err)
			}
			var saved int
			for _, n := range groups[:failed-1] {
				saved += n
			}
			inDoubt := groups[failed-1]
			notSaved := rowCount - saved - inDoubt
			if len(allRows(t, s)) != saved || members != failed {
				t.Fatalf("batch continued past the failed member or lost earlier rows: members=%d", members)
			}
			s.tiered.engine.mu.Lock()
			pending := s.tiered.engine.apps[app.Program].pending
			s.tiered.engine.mu.Unlock()
			if err := s.Close(); err != nil || pending != 0 {
				t.Fatalf("batch settlement: %d bytes left pending, close=%v", pending, err)
			}
			want := fmt.Sprintf("rows not saved: %d, rows that may be saved: %d", notSaved, inDoubt)
			if len(reports) != 2 || !strings.Contains(reports[0], "saving stopped, "+want) ||
				!strings.Contains(reports[1], "saving stopped at close, "+want) {
				t.Fatalf("batch counts did not distinguish its members: %v", reports)
			}
		})
	}
}

func TestUncertainMemberRetryKeepsBothRows(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprintf("reopen=%v", reopen), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			s, clock := openTiered(t, path, 1<<20, TierPolicy{Report: func(error) {}})
			s.mu.Lock()
			writer := &failingTierWriter{File: s.f, refuseCut: true, refuseSync: true}
			s.tiered.active = writer
			s.mu.Unlock()
			clock.Add(time.Second)
			row := tierRecord(LevelError, "an independently repeated record")
			if err := s.Write(row); !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "rows may be saved") {
				t.Fatalf("original outcome: %v", err)
			}
			want := 1
			if reopen {
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				s, _ = openTiered(t, path, 1<<20, TierPolicy{})
				want++
			} else {
				s.mu.Lock()
				writer.refuseCut, writer.refuseSync = false, false
				s.mu.Unlock()
				if err := s.Collect(); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Write(row); err != nil {
				t.Fatal(err)
			}
			got := allRows(t, s)
			if len(got) != want {
				t.Fatalf("caller retry left %d records, want %d", len(got), want)
			}
			for _, r := range got {
				if r.Record.Msg != row.Msg {
					t.Fatalf("caller retry changed saved content: %+v", r)
				}
			}
		})
	}
}

func TestUncertainMemberReopenStates(t *testing.T) {
	for _, state := range []string{"absent tail", "whole tail", "torn tail", "damaged tail"} {
		t.Run(state, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "records")
			archive := path + ".history"
			if err := os.Mkdir(archive, 0o700); err != nil {
				t.Fatal(err)
			}
			at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
			app := tierEmitter(t, "restart-app")
			stamp := &FileSink{retention: &fileRetention{now: func() time.Time { return at }}}
			row := func(message string) []byte {
				t.Helper()
				payload, err := encodeAttributed(recoveryRow(t, message), app, 65536)
				if err != nil {
					t.Fatal(err)
				}
				return stamp.stampLocked(payload)
			}
			prior, last := row("original row"), row("later member")
			firstDisk, lastDisk := recoveryMember(t, prior), recoveryMember(t, last)
			disk := firstDisk
			savedRows, originalSize := 1, int64(len(prior))
			switch state {
			case "whole tail":
				disk = slices.Concat(firstDisk, lastDisk)
				savedRows, originalSize = 2, int64(len(prior)+len(last))
			case "torn tail":
				disk = slices.Concat(firstDisk, lastDisk[:len(lastDisk)-4])
			case "damaged tail":
				disk = slices.Concat(firstDisk, lastDisk)
				disk[len(disk)-8] ^= 0x80
				savedRows = 0
			}
			segment := writeRecoverySegment(t, archive, 0, disk, at)
			s, _ := openTiered(t, path, 1<<20, TierPolicy{
				Now: func() time.Time { return at }, SegmentBytes: 8192,
				Report: func(err error) {
					var held retainedIndexHeld
					if state != "damaged tail" && !(state == "torn tail" && errors.As(err, &held)) {
						t.Error(err)
					}
				},
			})
			if state == "damaged tail" {
				originalSize = s.tiered.gzipReadLimit()
			}
			s.mu.Lock()
			base, timeFloor := s.tiered.activeBase, s.lastAt
			s.mu.Unlock()
			if base != originalSize || (savedRows > 0) != timeFloor.Equal(at) {
				t.Fatalf("reopened positions or time floor: base=%d time=%v", base, timeFloor)
			}
			expectedDisk := disk
			if state == "torn tail" {
				expectedDisk = firstDisk
			}
			if got, err := os.ReadFile(segment); err != nil || !bytes.Equal(got, expectedDisk) {
				t.Fatalf("reopen did not preserve the ruled file state: %v", err)
			}
			if charged := s.TierStats().Applications[app.Program].WrittenToday; (savedRows > 0) != (charged > 0) {
				t.Fatalf("reopen counted the wrong application bytes: %d", charged)
			}
			end, err := s.ScanApplicationHistory(EndCursor)
			if err != nil || end.Outcome != wire.PageOutcomePage || !end.AtEnd {
				t.Fatalf("reopened end: %+v, %v", end, err)
			}
			if err := s.Write(tierRecord(LevelWarn, "first row after recovery")); err != nil {
				t.Fatal(err)
			}
			next, err := s.ScanApplicationHistory(end.Next)
			if err != nil || len(next.Rows) != 1 || next.Rows[0].Before != end.Next ||
				next.Rows[0].Record.Msg != "first row after recovery" {
				t.Fatalf("new write did not continue at the saved end: %+v, %v", next, err)
			}
			if savedRows > 0 && len(allRows(t, s)) != savedRows+1 {
				t.Fatal("ordinary members were duplicated or omitted on reopen")
			}
		})
	}
}
