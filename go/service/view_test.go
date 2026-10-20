package service

import (
	"context"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// A text filter matches only what the reader receives: a private value of
// another program never matches, and an invalid selection or another
// selection's cursor is refused (LOG-V3, LOG-V4).
func TestViewTextMatchesOnlyReturnedValues(t *testing.T) {
	sink, ep, account := tieredHost(t, appPermit())
	engine, err := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "engine.exe"))
	if err != nil {
		t.Fatal(err)
	}
	emitter := logstore.Emitter{Version: 1, Account: account, Program: engine.Program, Key: engine.CapturedFileKey}
	if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "engine exit",
		Attrs: map[string]string{"crash.output.private": "a purple cat", "api_key": "sk-ant-api03-FIXTUREKEY0123456789abcdef"}}, emitter); err != nil {
		t.Fatal(err)
	}
	sink.Flush()
	views := wire.NewViewReaderClient(frameClient(ep))
	since := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	read := func(text string) wire.ViewPage {
		t.Helper()
		page, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since, Text: text}, "", 64)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("Read %q: %+v %v", text, page.Outcome, err)
		}
		return page
	}
	if page := read("engine exit"); len(page.Rows) != 1 || page.Rows[0].Record.Attrs["crash.output.private"] != "" {
		t.Fatalf("the engine's row: %+v", page.Rows)
	}
	for _, hidden := range []string{"purple cat", "FIXTUREKEY"} {
		if page := read(hidden); len(page.Rows) != 0 {
			t.Errorf("text %q matched a value the row does not show: %+v", hidden, page.Rows)
		}
	}
	empty := wire.ViewSelection{Programs: []string{}, Sources: []string{}, Since: since}
	if page, _ := views.Read(empty, "", 10); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("oa false with no sources: %s", page.Outcome)
	}
	first := read("engine exit")
	other := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since}
	if page, _ := views.Read(other, first.Next, 10); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("another selection's cursor: %s", page.Outcome)
	}
	if page, _ := views.Observe(other, first.Follow, 10, 0); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("another selection's follow cursor: %s", page.Outcome)
	}
	if page, _ := views.Observe(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since, Text: "engine exit"}, first.Next, 10, 0); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("a Read cursor given to Observe: %s", page.Outcome)
	}
}

// A record the store persists at admission waits in its batch until the
// next write. Read shows it at once, and the follow cursor Read returns
// starts after it, so the view never loses it between the two.
func TestViewReadsARecordStillQueuedForDisk(t *testing.T) {
	sink, ep, account := tieredHost(t, appPermit())
	engine, err := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "engine.exe"))
	if err != nil {
		t.Fatal(err)
	}
	emitter := logstore.Emitter{Version: 1, Account: account, Program: engine.Program, Key: engine.CapturedFileKey}
	if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "queued warning"}, emitter); err != nil {
		t.Fatal(err)
	}
	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)}
	page, err := views.Read(selection, "", 64)
	if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Rows) != 1 || page.Rows[0].Record.Msg != "queued warning" {
		t.Fatalf("Read %+v %v", page, err)
	}
	if later, err := views.Observe(selection, page.Follow, 64, 0); err != nil || len(later.Rows) != 0 {
		t.Fatalf("Observe repeated the row: %+v %v", later.Rows, err)
	}
}

// A native row's severity reads on OA's scale in the view, so one level
// filter selects alike across sources.
func TestNativeViewLevelUsesTheOAScale(t *testing.T) {
	for _, c := range []struct {
		source string
		native int64
		want   logstore.Level
	}{
		{"windows/system", 1, logstore.LevelError}, {"windows/application", 2, logstore.LevelError}, {"windows/application", 3, logstore.LevelWarn},
		{"windows/application", 4, logstore.LevelInfo}, {"windows/application", 0, logstore.LevelInfo}, {"windows/application", 5, logstore.LevelDebug},
		{"linux/system-journal", 2, logstore.LevelError}, {"linux/user-journal", 3, logstore.LevelError}, {"linux/system-journal", 4, logstore.LevelWarn},
		{"linux/system-journal", 6, logstore.LevelInfo}, {"macos/oslog", 5, logstore.LevelInfo}, {"macos/oslog", 7, logstore.LevelDebug},
	} {
		if got := nativeViewLevel(c.source, c.native); got != int64(c.want) {
			t.Errorf("%s level %d: %d, want %d", c.source, c.native, got, c.want)
		}
	}
}

func viewAppEmitter(t *testing.T, account, name string) logstore.Emitter {
	t.Helper()
	resource, err := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), name))
	if err != nil {
		t.Fatal(err)
	}
	return logstore.Emitter{Version: 1, Account: account, Program: resource.Program, Key: resource.CapturedFileKey}
}

// Paging toward older rows returns every row once in time order, also when
// the scan is bounded and instants are written at different precisions
// (security review S2, S3).
func TestViewPagesEveryRowOnceAcrossPrecisions(t *testing.T) {
	saved := viewScanMax
	viewScanMax = 400
	t.Cleanup(func() { viewScanMax = saved })
	sink, ep, account := tieredHost(t, appPermit())
	app := viewAppEmitter(t, account, "app.exe")
	base := time.Now().Add(-10 * time.Minute).UTC().Truncate(time.Second)
	want := 0
	for i := 0; i < 30; i++ {
		at := base.Add(time.Duration(i) * time.Second)
		for j, offset := range []time.Duration{0, 120 * time.Millisecond, 120 * time.Millisecond, 123400 * time.Microsecond} {
			rec := logstore.Record{Schema: 1, Level: logstore.LevelWarn, Msg: "row " + string(rune('a'+i)) + string(rune('a'+j)), Time: logstore.Timestamp{Time: at.Add(offset)}}
			if err := sink.AdmitAttributed(rec, app); err != nil {
				t.Fatal(err)
			}
			want++
		}
	}
	sink.Flush()
	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: base.Add(-time.Minute).Format(time.RFC3339Nano)}
	seen := map[string]int{}
	var last time.Time
	cursor := ""
	for i := 0; i < 200; i++ {
		page, err := views.Read(selection, cursor, 4)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("page %d: %+v %v", i, page.Outcome, err)
		}
		for _, row := range page.Rows {
			at, _ := time.Parse(time.RFC3339Nano, row.Record.Time)
			if !last.IsZero() && at.After(last) {
				t.Fatalf("%s after %s", row.Record.Time, last)
			}
			last = at
			seen[row.Record.Msg]++
		}
		if page.AtEnd {
			break
		}
		cursor = page.Next
	}
	if len(seen) != want {
		t.Errorf("%d of %d rows", len(seen), want)
	}
	for msg, n := range seen {
		if n != 1 {
			t.Errorf("%s returned %d times", msg, n)
		}
	}
}

// Following a burst of large records stays within one frame and advances
// (security review B2); a cursor of another runtime continues from the end
// with oa named in gaps (S5).
func TestViewObserveStaysWithinAFrameAndFailsOpen(t *testing.T) {
	sink, ep, account := tieredHost(t, appPermit())
	views := wire.NewViewReaderClient(frameClient(ep))
	since := time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since}
	first, err := views.Read(selection, "", 1)
	if err != nil || first.Follow == "" {
		t.Fatalf("follow: %v", err)
	}
	big := strings.Repeat("x", 15<<10)
	total := 0
	for a := 0; a < 3; a++ {
		app := viewAppEmitter(t, account, "app"+strconv.Itoa(a)+".exe")
		for i := 0; i < 50; i++ {
			if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelInfo, Msg: big}, app); err != nil {
				t.Fatal(err)
			}
			total++
		}
	}
	got := 0
	follow := first.Follow
	for i := 0; i < 20 && got < total; i++ {
		page, err := views.Observe(selection, follow, 256, 0)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("Observe %d: %+v %v", i, page.Outcome, err)
		}
		if size := len(wire.EncodeViewPage(&page)); size > 1<<20 {
			t.Fatalf("a page of %d bytes", size)
		}
		got += len(page.Rows)
		follow = page.Follow
	}
	if got != total {
		t.Fatalf("followed %d of %d", got, total)
	}
	_, other, _ := tieredHost(t, appPermit())
	page, err := wire.NewViewReaderClient(frameClient(other)).Observe(selection, follow, 10, 0)
	if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Gaps) != 1 || page.Gaps[0] != "oa" {
		t.Fatalf("another runtime's cursor: %+v %v", page, err)
	}
}

// A revoked decision ends delivery within a wait: rights are decided again
// on every read (security review S1).
func TestViewObserveDecidesRightsOnEveryRead(t *testing.T) {
	var denied atomic.Bool
	policy := appPermit()
	policy.Check = func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if denied.Load() {
			return nil, errNotPerson
		}
		allowed := make([]bool, len(q.Emitters))
		for i := range allowed {
			allowed[i] = true
		}
		return allowed, nil
	}
	sink, ep, account := tieredHost(t, policy)
	app := viewAppEmitter(t, account, "app.exe")
	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)}
	first, err := views.Read(selection, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan wire.ViewPage, 1)
	go func() {
		page, _ := views.Observe(selection, first.Follow, 16, 2000)
		done <- page
	}()
	time.Sleep(300 * time.Millisecond)
	denied.Store(true)
	time.Sleep(300 * time.Millisecond)
	sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelInfo, Msg: "after the revocation"}, app)
	if page := <-done; len(page.Rows) != 0 {
		t.Fatalf("a revoked program's row arrived: %+v", page.Rows)
	}
}

// A program path longer than ViewRow.program's bound leaves the field empty
// and keeps the row (security review S4).
func TestViewRowWithALongProgramPath(t *testing.T) {
	sink, ep, account := tieredHost(t, appPermit())
	long := filepath.Join(t.TempDir(), strings.Repeat("d", 200), strings.Repeat("e", 200), strings.Repeat("f", 200), strings.Repeat("g", 200), strings.Repeat("h", 200), "app.exe")
	resource, err := logstore.PrepareApplicationResource(long)
	if err != nil {
		t.Skipf("a long program path: %v", err)
	}
	app := logstore.Emitter{Version: 1, Account: account, Program: resource.Program, Key: resource.CapturedFileKey}
	if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "from a deep folder"}, app); err != nil {
		t.Fatal(err)
	}
	sink.Flush()
	page, err := wire.NewViewReaderClient(frameClient(ep)).Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)}, "", 16)
	if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Rows) != 1 || page.Rows[0].Program != "" {
		t.Fatalf("Read: %+v %v", page, err)
	}
}
