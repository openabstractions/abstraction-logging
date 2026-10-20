package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

var oslogFixtureZone = time.FixedZone("fixture", 2*3600)

func oslogFixtureLine(at time.Time, message string, extra map[string]any) string {
	fields := map[string]any{
		"timezoneName": "", "messageType": "Default", "eventType": "logEvent", "source": nil, "formatString": "%s",
		"userID": 501, "activityIdentifier": 0, "subsystem": "com.example.fixture", "category": "tests", "threadID": 77,
		"bootUUID": "BOOT", "processImagePath": "/usr/libexec/fixtured", "senderImagePath": "/usr/lib/libfixture.dylib",
		"timestamp": at.In(oslogFixtureZone).Format("2006-01-02 15:04:05.000000-0700"), "machTimestamp": at.UnixNano(),
		"eventMessage": message, "traceID": 9, "processID": 4242, "parentActivityIdentifier": 0,
		"backtrace": map[string]any{"frames": []any{map[string]any{"imageOffset": 1}}},
	}
	for key, value := range extra {
		if value == nil {
			delete(fields, key)
		} else {
			fields[key] = value
		}
	}
	data, _ := json.Marshal(fields)
	return string(data)
}

// oslogFixtureRunner stands in for /usr/bin/log show: it writes the lines
// whose time is within --start and --end (inclusive, whole seconds), then
// the closing count object, and cuts its output at limit like the runner.
type oslogFixtureRunner struct {
	lines []oslogFixtureEntry
	limit int
	err   error
	runs  [][]string
}

type oslogFixtureEntry struct {
	at   time.Time
	line string
}

func (r *oslogFixtureRunner) add(at time.Time, message string) {
	r.lines = append(r.lines, oslogFixtureEntry{at: at, line: oslogFixtureLine(at, message, nil)})
}

func (r *oslogFixtureRunner) CommandPath(name string) (string, error) {
	if name != "log" {
		return "", fmt.Errorf("unexpected command %q", name)
	}
	return "/usr/bin/log", nil
}

func (r *oslogFixtureRunner) Run(_ context.Context, path string, args ...string) ([]byte, error) {
	r.runs = append(r.runs, append([]string(nil), args...))
	if r.err != nil {
		return nil, r.err
	}
	if path != "/usr/bin/log" || len(args) < 3 || args[0] != "show" || args[1] != "--style" || args[2] != "ndjson" {
		return nil, fmt.Errorf("unexpected invocation %s %v", path, args)
	}
	start, end := time.Time{}, time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 3; i+1 < len(args); i += 2 {
		value, err := time.Parse(oslogTimeLayout, args[i+1])
		if err != nil || value.Nanosecond() != 0 {
			return nil, fmt.Errorf("log: Failed conversion of '%s'", args[i+1])
		}
		switch args[i] {
		case "--start":
			start = value
		case "--end":
			end = value
		default:
			return nil, fmt.Errorf("unexpected argument %q", args[i])
		}
	}
	var out strings.Builder
	count := 0
	for _, entry := range r.lines {
		if !entry.at.Before(start) && !entry.at.After(end) {
			out.WriteString(entry.line + "\n")
			count++
		}
	}
	fmt.Fprintf(&out, "{\"count\":%d,\"finished\":1}\n", count)
	data := []byte(out.String())
	if r.limit > 0 && len(data) > r.limit {
		return data[:r.limit], errNativeOutputLimit
	}
	return data, nil
}

func TestOSLogParserNormalizesAndSkipsNonEntries(t *testing.T) {
	base := time.Date(2026, 11, 23, 17, 16, 35, 668149000, time.UTC)
	huge := strings.Repeat("é", oslogMessageLimit)
	lines := []string{
		"Filtering the log data using \"type == 1\"",
		oslogFixtureLine(base.Add(time.Second), "later", map[string]any{"messageType": "Fault"}),
		oslogFixtureLine(base, "first", nil),
		"",
		`{"count":2,"finished":1}`,
		`{"timestamp":`,
		`{"timestamp":"yesterday","eventMessage":"x"}`,
		oslogFixtureLine(base, "wrong pid type", map[string]any{"processID": map[string]any{}}),
		oslogFixtureLine(base, huge, map[string]any{"messageType": "Error", "subsystem": strings.Repeat("s", 4000)}),
		oslogFixtureLine(base, "x", map[string]any{"eventMessage": strings.Repeat("y", oslogLineLimit)}),
		oslogFixtureLine(base, "\xff\xfebad", map[string]any{"messageType": "Debug", "processImagePath": nil, "userID": nil}),
		oslogFixtureLine(base.Add(2*time.Second), "no newline", map[string]any{"messageType": "Info"}),
	}
	entries := parseOSLog([]byte(strings.Join(lines, "\n")))
	if len(entries) != 5 {
		t.Fatalf("parsed %d entries: %+v", len(entries), entries)
	}
	first := entries[0].entry
	if first.Record.Msg != "first" || first.Record.Time != "2026-11-23T17:16:35.668149Z" || first.Record.Level != 5 || len(first.Record.Identity) != 0 {
		t.Fatalf("first record %+v", first.Record)
	}
	if p := first.Producer; p.Exe != "/usr/libexec/fixtured" || p.Program != "fixtured" || p.PID != 4242 || p.UID != 501 || p.GID != -1 || p.Provider != "/usr/lib/libfixture.dylib" {
		t.Fatalf("producer %+v", p)
	}
	for name, want := range map[string]string{"SUBSYSTEM": "com.example.fixture", "CATEGORY": "tests", "MESSAGE_TYPE": "Default", "EVENT_TYPE": "logEvent", "SENDER_IMAGE_PATH": "/usr/lib/libfixture.dylib", "THREAD_ID": "77", "TRACE_ID": "9", "BOOT_UUID": "BOOT"} {
		if first.Record.Attrs[name] != want {
			t.Fatalf("attr %s = %q, want %q", name, first.Record.Attrs[name], want)
		}
	}
	if _, ok := first.Record.Attrs["ACTIVITY_ID"]; ok {
		t.Fatal("a zero activity identifier was kept")
	}
	bounded := entries[1].entry.Record
	if bounded.Level != 3 || len(bounded.Msg) > oslogMessageLimit || !utf8.ValidString(bounded.Msg) || len(bounded.Attrs["SUBSYSTEM"]) != oslogFieldLimit {
		t.Fatalf("bounded entry: level %d, msg %d bytes, subsystem %d bytes", bounded.Level, len(bounded.Msg), len(bounded.Attrs["SUBSYSTEM"]))
	}
	invalid := entries[2].entry
	if invalid.Record.Level != 7 || !utf8.ValidString(invalid.Record.Msg) || !strings.HasSuffix(invalid.Record.Msg, "bad") || invalid.Producer.Program != "" || invalid.Producer.UID != -1 {
		t.Fatalf("invalid UTF-8 entry %+v %+v", invalid.Record, invalid.Producer)
	}
	if entries[3].entry.Record.Level != 2 || entries[4].entry.Record.Msg != "no newline" || entries[4].entry.Record.Level != 6 {
		t.Fatalf("ordering or levels: %+v / %+v", entries[3].entry.Record, entries[4].entry.Record)
	}
	if entries[0].key == entries[1].key {
		t.Fatal("distinct lines share a key")
	}
}

// TestOSLogParserSurvivesMutatedInput cuts and corrupts a valid line many
// ways; the parser returns only bounded, valid entries and never panics.
func TestOSLogParserSurvivesMutatedInput(t *testing.T) {
	line := oslogFixtureLine(time.Date(2026, 11, 23, 1, 2, 3, 4000, time.UTC), "mutate é me", nil)
	check := func(input []byte) {
		t.Helper()
		for _, entry := range parseOSLog(input) {
			if !utf8.ValidString(entry.entry.Record.Msg) || len(entry.entry.Record.Msg) > oslogMessageLimit || entry.entry.Producer == nil {
				t.Fatalf("unbounded entry from %q", input)
			}
		}
	}
	for i := 0; i <= len(line); i++ {
		check([]byte(line[:i]))
	}
	random := rand.New(rand.NewSource(7))
	for i := 0; i < 5000; i++ {
		data := []byte(line)
		for flips := 1 + random.Intn(4); flips > 0; flips-- {
			data[random.Intn(len(data))] = byte(random.Intn(256))
		}
		check(data)
	}
}

func FuzzParseOSLog(f *testing.F) {
	f.Add([]byte(oslogFixtureLine(time.Unix(1_800_000_000, 0), "seed", nil) + "\n{\"count\":1,\"finished\":1}\n"))
	f.Add([]byte(`{"timestamp":"2026-11-23 10:00:00.1+0000","processID":1e99,"userID":-1}`))
	f.Add([]byte("{\n{}\n\x00"))
	f.Fuzz(func(t *testing.T, data []byte) {
		for _, entry := range parseOSLog(data) {
			if !utf8.ValidString(entry.entry.Record.Msg) || len(entry.entry.Record.Msg) > oslogMessageLimit {
				t.Fatalf("unbounded entry")
			}
		}
	})
}

func TestOSLogCursorGrammar(t *testing.T) {
	good := encodeOSLogCursor(oslogPosition{micros: 12, count: 2, hash: oslogGroupHash(nil)})
	if p, err := decodeOSLogCursor(good); err != nil || p.micros != 12 || p.count != 2 {
		t.Fatalf("%q: %+v %v", good, p, err)
	}
	hash := oslogGroupHash(nil)
	for _, bad := range []string{"", "12:2", "0:0:" + hash, "-1:0:" + hash, "012:0:" + hash, "12:-1:" + hash, "12:+1:" + hash, "12:1:" + strings.ToUpper(hash), "12:1:" + hash[:62], "12:1:" + hash + ":x", "a:1:" + hash} {
		if _, err := decodeOSLogCursor(bad); err == nil {
			t.Fatalf("decoded %q", bad)
		}
	}
}

func TestOSLogReadPagesByCursorAndReportsGaps(t *testing.T) {
	base := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	runner := &oslogFixtureRunner{}
	runner.add(base.Add(100*time.Millisecond), "zero")
	runner.add(base.Add(1500*time.Millisecond), "one")
	runner.add(base.Add(1500*time.Millisecond), "two")
	runner.add(base.Add(2*time.Second), "three")
	source := newOSLogSource(runner)
	ctx := context.Background()
	if d, err := source.Describe(ctx); err != nil || d.Availability.String() != "available" || d.ID != "macos/oslog" {
		t.Fatalf("descriptor %+v, %v", d, err)
	}
	page, err := source.Read(ctx, "", 2, 65536)
	if err != nil || page.Outcome.String() != "page" || len(page.Entries) != 2 || page.Entries[1].Record.Msg != "one" || page.AtEnd {
		t.Fatalf("first page %+v, %v", page, err)
	}
	if strings.Join(runner.runs[0], " ") != "show --style ndjson" {
		t.Fatalf("first read arguments %v", runner.runs[0])
	}
	middle := page.Next
	page, err = source.Read(ctx, middle, 2, 65536)
	if err != nil || len(page.Entries) != 2 || page.Entries[0].Record.Msg != "two" || page.Entries[1].Record.Msg != "three" || !page.AtEnd {
		t.Fatalf("continued page %+v, %v", page, err)
	}
	if got := strings.Join(runner.runs[1], " "); got != "show --style ndjson --start 2026-11-23 10:00:01+0000" {
		t.Fatalf("continued read arguments %q", got)
	}
	end, err := source.Read(ctx, page.Next, 2, 65536)
	if err != nil || len(end.Entries) != 0 || !end.AtEnd || end.Next != page.Next {
		t.Fatalf("at end %+v, %v", end, err)
	}
	runner.add(base.Add(3*time.Second), "four")
	if more, err := source.Read(ctx, page.Next, 2, 65536); err != nil || len(more.Entries) != 1 || more.Entries[0].Record.Msg != "four" {
		t.Fatalf("appended entry %+v, %v", more, err)
	}

	runner.lines[1].line = oslogFixtureLine(runner.lines[1].at, "one, changed", nil)
	if gap, err := source.Read(ctx, middle, 2, 65536); err != nil || gap.Outcome.String() != "gap" {
		t.Fatalf("changed anchor %+v, %v", gap, err)
	}
	runner.lines = runner.lines[3:]
	if gap, err := source.Read(ctx, middle, 2, 65536); err != nil || gap.Outcome.String() != "gap" {
		t.Fatalf("retained-away anchor %+v, %v", gap, err)
	}
	if gap, err := source.Read(ctx, "not-a-cursor", 2, 65536); err != nil || gap.Outcome.String() != "gap" {
		t.Fatalf("bad cursor %+v, %v", gap, err)
	}
	if large, err := source.Read(ctx, "", 1, 10); err != nil || large.Outcome.String() != "record_too_large" {
		t.Fatalf("tiny byte bound %+v, %v", large, err)
	}
}

func TestOSLogReadAtTheOutputBound(t *testing.T) {
	base := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	runner := &oslogFixtureRunner{}
	for i := 0; i < 20; i++ {
		runner.add(base.Add(time.Duration(i)*time.Millisecond), fmt.Sprintf("entry %d", i))
	}
	one := len(runner.lines[0].line) + 1
	runner.limit = 3*one + one/2
	source := newOSLogSource(runner)
	page, err := source.Read(context.Background(), "", 10, 65536)
	if err != nil || len(page.Entries) != 3 || page.AtEnd {
		t.Fatalf("cut page %+v, %v", page, err)
	}
	runner.limit = one / 2
	if _, err := source.Read(context.Background(), "", 10, 65536); !errors.Is(err, errOSLogPageBound) {
		t.Fatalf("no whole entry under the bound: %v", err)
	}
}

func TestOSLogReadWindowBothDirections(t *testing.T) {
	base := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	runner := &oslogFixtureRunner{}
	for i := 0; i < 1200; i++ {
		runner.add(base.Add(time.Duration(i)*100*time.Millisecond), fmt.Sprintf("entry %04d", i))
	}
	source := newOSLogSource(runner)
	ctx := context.Background()
	from, to := base.Add(10*time.Second+50*time.Millisecond), base.Add(90*time.Second)
	oldest, _, err := source.readWindow(ctx, from, to, false, 3)
	if err != nil || len(oldest) != 3 || oldest[0].Record.Msg != "entry 0101" || oldest[2].Record.Msg != "entry 0103" {
		t.Fatalf("oldest first %+v, %v", oldest, err)
	}
	if got := strings.Join(runner.runs[0], " "); got != "show --style ndjson --start 2026-11-23 10:00:10+0000 --end 2026-11-23 10:01:31+0000" {
		t.Fatalf("window arguments %q", got)
	}
	newest, _, err := source.readWindow(ctx, from, to, true, 120)
	if err != nil || len(newest) != 120 || newest[0].Record.Msg != "entry 0900" || newest[119].Record.Msg != "entry 0781" {
		t.Fatalf("newest first: %d entries, %v", len(newest), err)
	}
	all, _, err := source.readWindow(ctx, from, to, true, 10000)
	if err != nil || len(all) != 800 || all[0].Record.Msg != "entry 0900" || all[799].Record.Msg != "entry 0101" {
		t.Fatalf("whole window newest first: %d, %v", len(all), err)
	}
	for i := 1; i < len(all); i++ {
		if all[i].Record.Msg >= all[i-1].Record.Msg {
			t.Fatalf("out of order or repeated at %d: %s after %s", i, all[i].Record.Msg, all[i-1].Record.Msg)
		}
	}
	// A bound of about 25 entries per run halves the slice until it fits.
	runner.limit = 25 * (len(runner.lines[0].line) + 1)
	runner.runs = nil
	bounded, _, err := source.readWindow(ctx, from, to, true, 40)
	if err != nil || len(bounded) != 40 || bounded[0].Record.Msg != "entry 0900" || bounded[39].Record.Msg != "entry 0861" {
		t.Fatalf("bounded newest first: %d, %v", len(bounded), err)
	}
	if len(runner.runs) > oslogMaxRuns {
		t.Fatalf("%d runs", len(runner.runs))
	}
	for i := 1; i < len(bounded); i++ {
		if bounded[i].Record.Msg >= bounded[i-1].Record.Msg {
			t.Fatalf("bounded walk out of order at %d", i)
		}
	}
}

func TestOSLogCurrentCursorAnchorsOnNewestEntry(t *testing.T) {
	base := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	runner := &oslogFixtureRunner{}
	runner.add(base, "old")
	runner.add(base.Add(time.Hour), "newest a")
	runner.add(base.Add(time.Hour), "newest b")
	source := newOSLogSource(runner)
	source.now = func() time.Time { return base.Add(time.Hour + time.Minute) }
	ctx := context.Background()
	cursor, err := source.CurrentCursor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := decodeOSLogCursor(cursor); err != nil || p.micros != base.Add(time.Hour).UnixMicro() || p.count != 2 {
		t.Fatalf("current cursor %q: %+v %v", cursor, p, err)
	}
	page, err := source.Read(ctx, cursor, 10, 65536)
	if err != nil || len(page.Entries) != 0 || !page.AtEnd {
		t.Fatalf("read at the current end %+v, %v", page, err)
	}
	runner.add(base.Add(time.Hour+2*time.Minute), "after")
	page, err = source.Read(ctx, cursor, 10, 65536)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Record.Msg != "after" {
		t.Fatalf("read after the baseline %+v, %v", page, err)
	}

	empty := newOSLogSource(&oslogFixtureRunner{})
	empty.now = source.now
	baseline, err := empty.CurrentCursor(ctx)
	if p, perr := decodeOSLogCursor(baseline); err != nil || perr != nil || p.count != 0 || p.micros != source.now().UnixMicro() {
		t.Fatalf("empty baseline %q: %v %v", baseline, err, perr)
	}
}

func TestOSLogRefusalIsPermissionDenied(t *testing.T) {
	runner := &oslogFixtureRunner{err: errors.New("/usr/bin/log: exit status 64: log: Must be admin to run 'show' command")}
	source := newOSLogSource(runner)
	ctx := context.Background()
	if _, err := source.Read(ctx, "", 1, 65536); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("Read: %v", err)
	}
	if _, _, err := source.readWindow(ctx, time.Unix(1, 0), time.Unix(2, 0), true, 1); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("readWindow: %v", err)
	}
	if _, err := source.CurrentCursor(ctx); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("CurrentCursor: %v", err)
	}
	missing := newOSLogSource(&fixtureMissingCommand{})
	if _, err := missing.Describe(ctx); err == nil {
		t.Fatal("described a source without its tool")
	}
}

type fixtureMissingCommand struct{}

func (fixtureMissingCommand) CommandPath(string) (string, error) { return "", errors.New("not found") }
func (fixtureMissingCommand) Run(context.Context, string, ...string) ([]byte, error) {
	return nil, errors.New("not run")
}

// TestOSLogThroughSourceService reads the source through SourceService's
// checks and sealed cursors.
func TestOSLogThroughSourceService(t *testing.T) {
	base := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	runner := &oslogFixtureRunner{}
	runner.add(base, "one")
	runner.lines = append(runner.lines, oslogFixtureEntry{at: base.Add(time.Second), line: oslogFixtureLine(base.Add(time.Second), "two", map[string]any{"subsystem": "password-store"})})
	service, err := NewSourceService(newOSLogSource(runner))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	page, err := service.Read(ctx, "macos/oslog", "", 1, 65536)
	if err != nil || page.Outcome.String() != "page" || len(page.Records) != 1 || page.AtEnd {
		t.Fatalf("first %+v, %v", page, err)
	}
	page, err = service.Read(ctx, "macos/oslog", page.Next, 1, 65536)
	if err != nil || len(page.Records) != 1 || page.Records[0].Record.Msg != "two" || !page.AtEnd {
		t.Fatalf("second %+v, %v", page, err)
	}
	start, err := service.StartAtEnd(ctx, "macos/oslog")
	if err != nil || start.Outcome.String() != "page" || start.Next == "" {
		t.Fatalf("start at end %+v, %v", start, err)
	}
}
