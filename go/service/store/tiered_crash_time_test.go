package store

import (
	"testing"
	"time"
)

// A crash admitted at the earlier time it happened persists, as its context
// from before it, the records that arrived before that time and none that
// arrived after it (LOG-S18; ruling 2026-11-24 generated-only-2 6(c)).
func TestTieredCrashAtAnEarlierTimeTakesItsContextFromBeforeThatTime(t *testing.T) {
	f := newContextFixture(t)
	f.s.AdmitAttributed(tierRecord(LevelInfo, "before the crash"), f.app)
	f.clock.Add(5 * time.Second)
	crashed := f.clock.Now()
	f.clock.Add(5 * time.Second)
	f.s.AdmitAttributed(tierRecord(LevelInfo, "after the crash, before the report"), f.app)
	f.clock.Add(time.Second)
	if err := f.s.AdmitAttributedAt(tierRecord(LevelError+4, "crash"), f.app, crashed); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Flush(); err != nil {
		t.Fatal(err)
	}
	var context []string
	crash := false
	for _, row := range contextRows(t, f.s) {
		if row.msg == "crash" {
			crash = true
			continue
		}
		if row.mark != "" {
			context = append(context, row.msg)
		}
	}
	if !crash || len(context) != 1 || context[0] != "before the crash" {
		t.Fatalf("crash persisted %v, context %q", crash, context)
	}
}

// A zero time is the arrival, as AdmitAttributed: both records are context.
func TestTieredCrashAtArrivalTakesItsContextFromBeforeArrival(t *testing.T) {
	f := newContextFixture(t)
	f.s.AdmitAttributed(tierRecord(LevelInfo, "first"), f.app)
	f.clock.Add(5 * time.Second)
	f.s.AdmitAttributed(tierRecord(LevelInfo, "second"), f.app)
	f.clock.Add(time.Second)
	if err := f.s.AdmitAttributedAt(tierRecord(LevelError+4, "crash"), f.app, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Flush(); err != nil {
		t.Fatal(err)
	}
	var context []string
	for _, row := range contextRows(t, f.s) {
		if row.mark != "" {
			context = append(context, row.msg)
		}
	}
	if len(context) != 2 {
		t.Fatalf("context %q", context)
	}
}
