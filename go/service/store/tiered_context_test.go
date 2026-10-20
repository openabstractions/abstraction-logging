package store

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// contextFixture is a store with an application, the runtime that writes
// request records about it, the engine those records name, and an unrelated
// second application (ruling C4 of 2026-11-23, stage L1b).
type contextFixture struct {
	s                         *FileSink
	clock                     *tierClock
	app, runtime, engine, two Emitter
}

func newContextFixture(t *testing.T) contextFixture {
	t.Helper()
	s, clock := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	return contextFixture{s: s, clock: clock, app: tierEmitter(t, "app"), runtime: tierEmitter(t, "runtime"), engine: tierEmitter(t, "engine"), two: tierEmitter(t, "second")}
}

// request writes the runtime's request record about the application, served
// by the engine, as serve's writeInferenceLog does.
func (f contextFixture) request(t *testing.T) {
	t.Helper()
	out, err := WithEmitter(f.s, f.runtime)
	if err != nil {
		t.Fatal(err)
	}
	if out, err = AboutCaller(out, f.app.Program); err != nil {
		t.Fatal(err)
	}
	if out, err = ServedBy(out, f.engine.Program); err != nil {
		t.Fatal(err)
	}
	if err := out.Write(tierRecord(LevelInfo, "inference call")); err != nil {
		t.Fatal(err)
	}
}

// each writes one INFO record from the application, the runtime, the engine
// and the second application, then advances the clock.
func (f contextFixture) each(label string, step time.Duration) {
	for _, em := range []Emitter{f.app, f.runtime, f.engine, f.two} {
		f.s.AdmitAttributed(tierRecord(LevelInfo, label), em)
	}
	f.clock.Add(step)
}

type contextRow struct {
	program, msg, mark, anchor string
}

func contextRows(t *testing.T, s *FileSink) []contextRow {
	t.Helper()
	var out []contextRow
	for _, row := range allRows(t, s) {
		if row.Emitter == nil {
			t.Fatalf("unattributed row %+v", row.Record)
		}
		out = append(out, contextRow{row.Emitter.Program, row.Record.Msg, row.Record.Attrs[AttrContext], row.Record.Attrs[AttrContextAnchor]})
	}
	return out
}

func TestTieredErrorPersistsContextBeforeAndAfterFromItsAppAndServers(t *testing.T) {
	f := newContextFixture(t)
	f.each("long before", 31*time.Second)
	f.request(t)
	for i := 0; i < 30; i++ {
		f.each("before "+strconv.Itoa(i), time.Second)
	}
	f.s.AdmitAttributed(tierRecord(LevelError, "it broke"), f.app)
	f.s.Flush()
	before := f.s.TierStats().Applications
	for i := 0; i < 10; i++ {
		f.clock.Add(500 * time.Millisecond)
		f.each("after "+strconv.Itoa(i), 500*time.Millisecond)
	}
	f.each("long after", time.Second)
	f.s.Flush()

	counts := map[string]map[string]int{}
	anchors := map[string]bool{}
	for _, row := range contextRows(t, f.s) {
		if row.mark == "" {
			continue
		}
		if counts[row.program] == nil {
			counts[row.program] = map[string]int{}
		}
		counts[row.program][row.mark]++
		anchors[row.anchor] = true
		if row.msg == "long before" || row.msg == "long after" {
			t.Errorf("%s persisted outside the window: %+v", row.program, row)
		}
	}
	if got := counts[f.app.Program]; got[contextBeforeError] != 30 || got[contextAfterError] != 10 || got[contextOther] != 0 {
		t.Errorf("application context %v", got)
	}
	for name, em := range map[string]Emitter{"runtime": f.runtime, "engine": f.engine} {
		if got := counts[em.Program]; got[contextOther] != 40 || len(got) != 1 {
			t.Errorf("%s context %v", name, got)
		}
	}
	if got := counts[f.two.Program]; len(got) != 0 {
		t.Errorf("second application persisted as context: %v", got)
	}
	if len(anchors) != 1 || anchors[""] {
		t.Errorf("anchors %v", anchors)
	}

	// The context bytes count on the erroring application only.
	stats := f.s.TierStats().Applications
	for name, em := range map[string]Emitter{"runtime": f.runtime, "engine": f.engine, "second": f.two} {
		if got := stats[em.Program].WrittenToday; got != before[em.Program].WrittenToday || name != "runtime" && got != 0 {
			t.Errorf("%s budget changed: %d, %d before the window", name, got, before[em.Program].WrittenToday)
		}
	}
	if stats[f.app.Program].WrittenToday <= before[f.app.Program].WrittenToday {
		t.Errorf("application not charged for its after context: %d then %d", before[f.app.Program].WrittenToday, stats[f.app.Program].WrittenToday)
	}
}

func TestTieredFurtherErrorExtendsTheWindowOnce(t *testing.T) {
	f := newContextFixture(t)
	f.request(t)
	f.s.AdmitAttributed(tierRecord(LevelError, "first"), f.app)
	f.clock.Add(5 * time.Second)
	f.s.AdmitAttributed(tierRecord(LevelError, "second"), f.app) // window now ends at 15 s
	f.clock.Add(4 * time.Second)
	f.s.AdmitAttributed(tierRecord(LevelError, "third"), f.app) // no further extension
	for i := 0; i < 30; i++ {
		f.s.AdmitAttributed(tierRecord(LevelInfo, "t+"+strconv.Itoa(9+i)), f.app)
		f.clock.Add(time.Second)
	}
	f.s.Flush()
	var after []string
	for _, row := range contextRows(t, f.s) {
		if row.mark == contextAfterError {
			after = append(after, row.msg)
		}
	}
	if len(after) != 6 || after[0] != "t+9" || after[5] != "t+14" {
		t.Fatalf("after-error records %v", after)
	}
}

func TestTieredErrorContextIsBounded(t *testing.T) {
	f := newContextFixture(t)
	f.request(t)
	for i := 0; i < 300; i++ {
		f.each("before "+strconv.Itoa(i), 50*time.Millisecond)
	}
	f.s.AdmitAttributed(tierRecord(LevelError, "it broke"), f.app)
	for i := 0; i < 300; i++ {
		f.each("after "+strconv.Itoa(i), 10*time.Millisecond)
	}
	f.s.Flush()
	counts := map[string]int{}
	total := 0
	for _, row := range contextRows(t, f.s) {
		if row.mark != "" {
			counts[row.program+" "+row.mark]++
			total++
		}
	}
	want := map[string]int{
		f.app.Program + " " + contextBeforeError: 256,
		f.app.Program + " " + contextAfterError:  128,
		f.runtime.Program + " " + contextOther:   64,
		f.engine.Program + " " + contextOther:    64,
	}
	for key, n := range want {
		if counts[key] != n {
			t.Errorf("%s: %d records, want %d", key, counts[key], n)
		}
	}
	if total != 512 {
		t.Errorf("context records %d, want 512", total)
	}
}

func TestServedByNeedsARecordAboutACaller(t *testing.T) {
	f := newContextFixture(t)
	out, err := WithEmitter(f.s, f.runtime)
	if err != nil {
		t.Fatal(err)
	}
	same, err := ServedBy(out, f.engine.Program)
	if err != nil || same.(attributedWriter).emitter.Served != "" {
		t.Fatalf("ServedBy without a caller: %+v %v", same, err)
	}
	about, _ := AboutCaller(out, f.app.Program)
	if _, err := ServedBy(about, "bad\x00program"); err == nil {
		t.Fatal("invalid serving program accepted")
	}
}

// The ERROR carries the anchor of its context, which names this run's memory
// sequence.
func TestTieredErrorCarriesItsContextsAnchor(t *testing.T) {
	f := newContextFixture(t)
	f.request(t)
	f.each("before", time.Second)
	f.s.AdmitAttributed(tierRecord(LevelError, "it broke"), f.app)
	f.s.Flush()
	anchors := map[string]int{}
	var errorAnchor string
	for _, row := range contextRows(t, f.s) {
		if row.msg == "it broke" {
			errorAnchor = row.anchor
		} else if row.mark != "" {
			anchors[row.anchor]++
		}
	}
	if !strings.HasPrefix(errorAnchor, f.s.MemoryInstance()+":") || len(anchors) != 1 || anchors[errorAnchor] != 3 {
		t.Fatalf("ERROR anchor %q, context anchors %v", errorAnchor, anchors)
	}
}

// Other programs' context rows count on the erroring application's quota and
// on its budget after a restart, never on their emitters' (ruling C4).
func TestTieredContextOtherCountsOnTheErroringApplication(t *testing.T) {
	path := filepath.Join(t.TempDir(), "records.jsonl")
	policy := TierPolicy{ApplicationQuota: 24 << 10, SegmentBytes: 16 << 10, Rate: 1e9, Burst: 1e9}
	s, clock := openTiered(t, path, 64<<20, policy)
	app, runtime, engine := tierEmitter(t, "app"), tierEmitter(t, "runtime"), tierEmitter(t, "engine")
	f := contextFixture{s: s, clock: clock, app: app, runtime: runtime, engine: engine, two: tierEmitter(t, "second")}
	s.AdmitAttributed(tierRecord(LevelWarn, "engine warning"), engine)
	for i := 0; i < 200; i++ {
		f.request(t)
		for j := 0; j < 20; j++ {
			s.AdmitAttributed(tierRecord(LevelInfo, "engine "+uniqueText(i*20+j)), engine)
		}
		s.AdmitAttributed(tierRecord(LevelError, "app "+uniqueText(i)), app)
		clock.Add(11 * time.Second)
		if i%10 == 0 {
			s.Flush()
		}
	}
	s.Flush()
	s.mu.Lock()
	engineKept, appKept := s.keptLocked(engine.Program), s.keptLocked(app.Program)
	s.mu.Unlock()
	if engineKept > 4096 || appKept > 24<<10 || appKept == 0 {
		t.Fatalf("kept: engine %d, app %d", engineKept, appKept)
	}
	rows := allRows(t, s)
	warned := false
	for _, row := range rows {
		warned = warned || row.Record.Msg == "engine warning"
	}
	if !warned {
		t.Fatal("the engine's own warning was evicted")
	}
	engineWritten := s.TierStats().Applications[engine.Program].WrittenToday
	for _, row := range rows {
		if _, ok := row.Record.Attrs["_oa_charge"]; ok {
			t.Fatalf("charge surfaced in a record: %+v", row.Record)
		}
	}
	s.Close()
	again, _ := openTiered(t, path, 64<<20, policy)
	stats := again.TierStats().Applications
	if stats[engine.Program].WrittenToday > engineWritten+1024 || stats[app.Program].WrittenToday == 0 {
		t.Fatalf("restored budgets: engine %d (had %d), app %d", stats[engine.Program].WrittenToday, engineWritten, stats[app.Program].WrittenToday)
	}
}

// Expired windows and links leave the engine's memory on the next tick.
func TestTieredContextStateIsPruned(t *testing.T) {
	f := newContextFixture(t)
	f.request(t)
	f.s.AdmitAttributed(tierRecord(LevelError, "it broke"), f.app)
	f.clock.Add(31 * time.Second)
	f.s.Flush()
	e := f.s.tiered.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.served) != 0 || len(e.windows) != 0 || e.apps[f.app.Program].after != nil {
		t.Fatalf("served %v, windows %d", e.served, len(e.windows))
	}
}
