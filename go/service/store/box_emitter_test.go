package store

import (
	"path/filepath"
	"testing"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// TestBoxesOfOneAppShareOneBudget: two boxes of one app emit under their own
// subjects and draw on one daily budget, counted on box:<app>; the app
// outside a box and another app's box keep budgets of their own (LOG-B1).
func TestBoxesOfOneAppShareOneBudget(t *testing.T) {
	const budget = 32 << 10
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{ApplicationDailyBudget: budget, Rate: 1e9, Burst: 1e9})
	box := func(subject string) Emitter {
		resource, err := PrepareApplicationResource(subject)
		if err != nil || resource.Program != subject || resource.CapturedFileKey != "" {
			t.Fatalf("a box is no emitter: %+v %v", resource, err)
		}
		e := Emitter{Version: 1, Account: "test-account", Program: resource.Program}
		if !e.valid() {
			t.Fatalf("emitter %s refused", subject)
		}
		return e
	}
	a, b := box("box:node-app/0123456789abcdef"), box("box:node-app/fedcba9876543210")
	other, outside := box("box:other-app/0123456789abcdef"), tierEmitter(t, "node-app")
	for i := 0; i < 8000; i++ {
		s.AdmitAttributed(tierRecord(LevelError, uniqueText(i)), []Emitter{a, b}[i%2])
		if i%500 == 0 {
			s.Flush()
		}
	}
	s.Flush()
	stats := s.TierStats()
	shared := stats.Applications[a.Program].WrittenToday + stats.Applications[b.Program].WrittenToday
	if shared > budget+8192 || stats.Applications[a.Program].WrittenToday == 0 || stats.Applications[b.Program].WrittenToday == 0 {
		t.Fatalf("two boxes wrote %d and %d of one budget %d", stats.Applications[a.Program].WrittenToday, stats.Applications[b.Program].WrittenToday, budget)
	}
	for _, e := range []Emitter{other, outside} {
		before := len(allRows(t, s))
		s.AdmitAttributed(tierRecord(LevelError, "own budget "+e.Program), e)
		s.Flush()
		if after := len(allRows(t, s)); after != before+1 {
			t.Fatalf("%s lost its own budget to the boxes: %d rows, %d before", e.Program, after, before)
		}
	}
	if budgetKey(a.Program) != "box:node-app" || budgetKey(outside.Program) != outside.Program {
		t.Fatalf("budget keys %s %s", budgetKey(a.Program), budgetKey(outside.Program))
	}
}

// TestABoxSubjectIsACallerStamp: a trusted record about a boxed caller keeps
// its box subject, and the box's own read matches it alone (LOG-B1).
func TestABoxSubjectIsACallerStamp(t *testing.T) {
	if !ValidApplicationResource(wire.ApplicationLogResource{Program: "box:node-app/0123456789abcdef"}) {
		t.Fatal("a box is no read target")
	}
	if ValidApplicationResource(wire.ApplicationLogResource{Program: "box:node-app"}) {
		t.Fatal("an app's boxes as one target")
	}
	if !SameCaller("box:node-app/0123456789abcdef", "box:node-app/0123456789abcdef") || SameCaller("box:node-app/0123456789abcdef", "box:node-app/fedcba9876543210") {
		t.Fatal("a box's records matched another box")
	}
}
