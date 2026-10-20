package service

import (
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// A crash@1 report's time is kept when it lies within the 24 hours before
// its arrival and not after it; any other time, and an absent one, is the
// arrival (LOG-S18; ruling 2026-11-24 generated-only-2 6(c)).
func TestReportedCrashTimeIsKeptWithinADay(t *testing.T) {
	arrival := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		text string
		want time.Time
	}{
		{"", time.Time{}},
		{wire.FormatTimestamp(arrival.Add(-time.Minute)), arrival.Add(-time.Minute)},
		{wire.FormatTimestamp(arrival.Add(-24 * time.Hour)), arrival.Add(-24 * time.Hour)},
		{wire.FormatTimestamp(arrival), arrival},
		{wire.FormatTimestamp(arrival.Add(-24*time.Hour - time.Microsecond)), time.Time{}},
		{wire.FormatTimestamp(arrival.Add(time.Microsecond)), time.Time{}},
		{"not a time", time.Time{}},
	} {
		if got := reportedCrashTime(c.text, arrival); !got.Equal(c.want) {
			t.Errorf("reportedCrashTime(%q) = %v, want %v", c.text, got, c.want)
		}
	}
}

// A report through the real crash@1 service is recorded at its time, and one
// whose time lies in the future carries the arrival time.
func TestCrashReportIsRecordedAtItsTime(t *testing.T) {
	sink, ep, _ := tieredHost(t, appPermit())
	client := wire.NewCrashReporterClient(frameClient(ep))
	crashed := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
	for _, c := range []wire.Crash{
		{Kind: wire.CrashKindFatal, Stack: "goroutine 1 [running]:", Value: "earlier", Time: wire.FormatTimestamp(crashed)},
		{Kind: wire.CrashKindFatal, Stack: "goroutine 1 [running]:", Value: "future", Time: wire.FormatTimestamp(time.Now().Add(time.Hour))},
	} {
		before := time.Now()
		if outcome, err := client.Report(c); err != nil || outcome != wire.CrashOutcomeRecorded {
			t.Fatalf("Report %q: %v %v", c.Value, outcome, err)
		}
		ring := waitRing(t, sink, 1)
		var got *time.Time
		for _, row := range ring {
			if row.Record.Attrs["crash.value"] == c.Value {
				at, err := time.Parse(time.RFC3339Nano, row.Record.Time)
				if err != nil {
					t.Fatal(err)
				}
				got = &at
			}
		}
		switch {
		case got == nil:
			t.Fatalf("no crash record %q", c.Value)
		case c.Value == "earlier" && !got.Equal(crashed):
			t.Errorf("the earlier crash is at %v, want %v", *got, crashed)
		case c.Value == "future" && got.Before(before.Add(-time.Second)):
			t.Errorf("the future crash is at %v, want its arrival after %v", *got, before)
		}
	}
}
