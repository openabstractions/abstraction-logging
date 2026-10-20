//go:build linux || darwin

package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRetainedHistoryTightensDirectoryOnceLocked(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	if err := os.Chmod(archive, 0o755); err != nil {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(filepath.Join(archive, "writer.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	if err := lockRetainedHistory(lock); err != nil {
		t.Fatal(err)
	}
	if sink, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, TierPolicy{}); sink != nil || !errors.Is(err, ErrRetentionOwner) {
		t.Fatalf("archive opened without the lock: %v", err)
	}
	if info, err := os.Stat(archive); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("lock refusal tightened the archive: %v, %v", info, err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, TierPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if info, err := os.Stat(archive); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("the locked archive did not get exact private mode: %v, %v", info, err)
	}
}

func TestRetainedHistoryPreservesReadOnlyOwnerMode(t *testing.T) {
	path := gapHistoryPath(t)
	archive := path + ".history"
	at := time.Date(2026, 11, 23, 9, 0, 0, 0, time.UTC)
	row := recoveryRow(t, "saved before owner write access was withheld")
	writeRecoverySegment(t, archive, 0, recoveryMember(t, row), at)
	if err := os.WriteFile(filepath.Join(archive, "writer.lock"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(archive, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(archive, 0o700) })
	s, err := OpenTieredFileSink(path, ResolvedLogsRetention{}, TierPolicy{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first := scanGapHistory(t, s, "")
	if first.KnownGap || !first.AtEnd || len(first.Rows) != 1 || first.Rows[0].Record.Msg != "saved before owner write access was withheld" {
		t.Fatalf("the read-only archive hid completed records: %+v", first)
	}
	if err := s.Collect(); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("read-only collection did not refuse maintenance: %v", err)
	}
	if err := s.Write(tierRecord(LevelWarn, "must wait for write access")); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("read-only archive permitted a write: %v", err)
	}
	if info, err := os.Stat(archive); err != nil || info.Mode().Perm() != 0o500 {
		t.Fatalf("the store widened owner access: %v, %v", info, err)
	}
	// Restore write access as the fixture's owner. OA never grants it.
	if err := os.Chmod(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(tierRecord(LevelWarn, "saved after owner restored write access")); err != nil {
		t.Fatal(err)
	}
	next := scanGapHistory(t, s, first.Next)
	if len(next.Rows) != 1 || next.Rows[0].Before != first.Next || next.Rows[0].Record.Msg != "saved after owner restored write access" {
		t.Fatalf("restored access changed the retained positions: %+v", next)
	}
}
