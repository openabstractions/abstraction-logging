//go:build darwin

package service

import (
	"context"
	"fmt"
	"github.com/openabstractions/abstraction-identity/go/testwait"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// TestOSLogReadsALoggedEntryByWindowAndCursor writes one entry through
// logger(1) and reads it back from the unified log with /usr/bin/log: by
// window in both directions, and by cursor from a baseline taken before it.
func TestOSLogReadsALoggedEntryByWindowAndCursor(t *testing.T) {
	source := nativePlatformSourceAdapters(execNativeCommandRunner{})[oslogSourceID].(*oslogSource)
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	if d, err := source.Describe(ctx); err != nil || d.Availability.String() != "available" {
		t.Fatalf("descriptor %+v, %v", d, err)
	}
	baseline, err := source.CurrentCursor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeOSLogCursor(baseline); err != nil {
		t.Fatalf("baseline %q: %v", baseline, err)
	}
	marker := fmt.Sprintf("oatestlognative%d", time.Now().UnixNano())
	from := time.Now().Add(-2 * time.Second)
	if out, err := exec.Command("/usr/bin/logger", "-t", "oatestlognative", marker).CombinedOutput(); err != nil {
		t.Fatalf("logger: %v %s", err, out)
	}
	find := func(entries []SourceEntry) int {
		for i, entry := range entries {
			if strings.Contains(entry.Record.Msg, marker) {
				return i
			}
		}
		return -1
	}
	var to time.Time
	for attempt := 0; ; attempt++ {
		to = time.Now().Add(time.Second)
		entries, _, err := source.readWindow(ctx, from, to, true, 10000)
		if err != nil {
			t.Fatal(err)
		}
		if i := find(entries); i >= 0 {
			entry := entries[i]
			if entry.Producer == nil || entry.Producer.Program != "logger" || entry.Producer.PID <= 0 || entry.Record.Time == "" {
				t.Fatalf("normalized entry %+v %+v", entry.Record, entry.Producer)
			}
			for j := 1; j < len(entries); j++ {
				if entries[j].Record.Time > entries[j-1].Record.Time && len(entries[j].Record.Time) == len(entries[j-1].Record.Time) {
					t.Fatalf("newest-first window out of order at %d", j)
				}
			}
			break
		}
		if attempt == 20 {
			t.Fatalf("logged entry not found among %d entries", len(entries))
		}
		time.Sleep(500 * time.Millisecond)
	}
	oldest, _, err := source.readWindow(ctx, from, to, false, 10000)
	if err != nil || find(oldest) < 0 {
		t.Fatalf("oldest-first window: %d entries, %v", len(oldest), err)
	}
	early, _, err := source.readWindow(ctx, from.Add(-time.Hour), from.Add(-time.Hour+time.Second), true, 100)
	if err != nil || find(early) >= 0 {
		t.Fatalf("earlier window: %v", err)
	}

	cursor := baseline
	for page := 0; ; page++ {
		result, err := source.Read(ctx, cursor, 256, 65536)
		if err != nil || result.Outcome.String() != "page" {
			t.Fatalf("page %d from the baseline: %+v, %v", page, result.Outcome, err)
		}
		if find(result.Entries) >= 0 {
			break
		}
		if result.AtEnd || page == 200 {
			t.Fatalf("cursor read ended after %d pages without the entry", page)
		}
		cursor = result.Next
	}
}
