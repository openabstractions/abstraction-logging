package store

import (
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// countedTierClock is a tierClock that counts its reads.
type countedTierClock struct {
	tierClock
	reads atomic.Int64
}

func (c *countedTierClock) Now() time.Time { c.reads.Add(1); return c.tierClock.Now() }

// still reports whether the store read its clock during span.
func (c *countedTierClock) still(span time.Duration) bool {
	before := c.reads.Load()
	time.Sleep(span)
	return c.reads.Load() == before
}

// A tiered store whose rows are written and synced stops its batch clock: its
// worker reads no clock until the next record arrives. That record is
// written by the worker's own clock, with no explicit Flush. A record kept in
// memory below the kept level opens an hour's level notice window, and the
// worker sleeps through it.
func TestQuietTieredStoreStopsItsBatchClock(t *testing.T) {
	clock := &countedTierClock{tierClock: tierClock{now: time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)}}
	maxUse := int64(64 << 20)
	s, err := OpenTieredFileSink(filepath.Join(t.TempDir(), "records.jsonl"), ResolvedLogsRetention{MaxUse: &maxUse},
		TierPolicy{Now: clock.Now, BatchInterval: 20 * time.Millisecond, Report: func(err error) { t.Logf("store report: %v", err) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	app := tierEmitter(t, "app")
	written := func(want int) {
		t.Helper()
		// The test binary's deadline bounds this wait.
		for len(allRows(t, s)) < want {
			time.Sleep(10 * time.Millisecond)
		}
	}
	settle := func() {
		t.Helper()
		// The sync of a written batch is due 30 seconds after the last one.
		clock.Add(time.Minute)
		for range 250 {
			if clock.still(100 * time.Millisecond) {
				return
			}
		}
		t.Fatal("the batch clock kept running after the rows were synced")
	}
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "first"), app); err != nil {
		t.Fatal(err)
	}
	written(1)
	settle()
	if !clock.still(300 * time.Millisecond) {
		t.Fatal("a quiet store read its clock")
	}
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "second"), app); err != nil {
		t.Fatal(err)
	}
	written(2)
	settle()
	if err := s.AdmitAttributed(tierRecord(LevelInfo, "kept in memory"), app); err != nil {
		t.Fatal(err)
	}
	settle()
	if !clock.still(300 * time.Millisecond) {
		t.Fatal("an open level notice window kept the batch clock running")
	}
}

// A tiered store whose only pending work is a written batch waiting for its
// sync sleeps until the sync is due: its worker reads no clock while the
// sync waits.
func TestUnsyncedTieredStoreSleepsUntilItsSync(t *testing.T) {
	clock := &countedTierClock{tierClock: tierClock{now: time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)}}
	maxUse := int64(64 << 20)
	s, err := OpenTieredFileSink(filepath.Join(t.TempDir(), "records.jsonl"), ResolvedLogsRetention{MaxUse: &maxUse},
		TierPolicy{Now: clock.Now, BatchInterval: 20 * time.Millisecond, CollapseWindow: time.Millisecond, Report: func(err error) { t.Logf("store report: %v", err) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.AdmitAttributed(tierRecord(LevelWarn, "first"), tierEmitter(t, "app")); err != nil {
		t.Fatal(err)
	}
	// The test binary's deadline bounds this wait.
	for len(allRows(t, s)) < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	// The record's repeat group closes; the sync stays 30 seconds away.
	clock.Add(time.Second)
	for range 250 {
		if clock.still(100 * time.Millisecond) {
			return
		}
	}
	t.Fatal("the batch clock kept running while the written rows waited for their sync")
}
