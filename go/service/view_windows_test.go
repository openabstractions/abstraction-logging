//go:build windows

package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"path/filepath"
	"strings"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// L7's service acceptance (architect ruling C3; RULING-2026-11-23 section 4):
// one view interleaves OA records and Event Log rows by time, newest first;
// follows a new row; filters by app, level and text; marks
// a crash row and its context; and never shows a program the reader may not
// read. The Application log is machine-wide: other programs add rows to it
// while the test reads.
func TestViewInterleavesOARecordsAndTheEventLog(t *testing.T) {
	dir := t.TempDir()
	app, _ := logstore.PrepareApplicationResource(filepath.Join(dir, "app.exe"))
	other, _ := logstore.PrepareApplicationResource(filepath.Join(dir, "other.exe"))
	policy := ApplicationHistoryPolicy{Fits: func(*identity.Peer, ApplicationHistoryQuery) bool { return true }, Check: func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if q.Selection == wire.ApplicationLogSelectionOneApp && logstore.SameApplicationResource(q.Target, other) {
			return nil, errNotPerson
		}
		allowed := make([]bool, len(q.Emitters))
		for i, e := range q.Emitters {
			allowed[i] = logstore.SameApplicationResource(e, app)
		}
		return allowed, nil
	}}
	sink, ep, account := tieredSourceHost(t, policy)
	appEmitter := logstore.Emitter{Version: 1, Account: account, Program: app.Program, Key: app.CapturedFileKey}
	otherEmitter := logstore.Emitter{Version: 1, Account: account, Program: other.Program, Key: other.CapturedFileKey}
	nonce := make([]byte, 6)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	source := "OATestLogView" + hex.EncodeToString(nonce)
	since := time.Now().Add(-time.Minute)
	write := func(level logstore.Level, msg string, em logstore.Emitter) {
		t.Helper()
		if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: level, Msg: msg}, em); err != nil {
			t.Fatal(err)
		}
		time.Sleep(15 * time.Millisecond)
	}
	write(logstore.LevelInfo, "app info one", appEmitter)
	reportTestEvents(t, source, source+" first event")
	time.Sleep(15 * time.Millisecond)
	write(logstore.LevelInfo, "app info two", appEmitter)
	write(logstore.LevelWarn, "other warning", otherEmitter)
	sink.AdmitAttributed(ObservedCrash{Kind: "panic", Value: "boom", Stack: "main.f()", Source: "hook"}.Record(), appEmitter)
	sink.Flush()

	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{"windows/application"}, IncludeOA: true, Since: since.UTC().Format(time.RFC3339Nano)}
	var rows []wire.ViewRow
	for deadline := viewTestEnd(t); ; time.Sleep(100 * time.Millisecond) {
		page, err := views.Read(selection, "", 256)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("Read %+v %v", page.Outcome, err)
		}
		rows = page.Rows
		if hasMsg(rows, source+" first event") || time.Now().After(deadline) {
			if len(page.Refused) != 0 {
				t.Errorf("refused %v for an all-programs view", page.Refused)
			}
			break
		}
	}
	index := map[string]int{}
	for i, row := range rows {
		if i > 0 && row.Record.Time > rows[i-1].Record.Time {
			t.Errorf("row %d is newer than row %d", i, i-1)
		}
		key := row.Record.Msg
		if strings.Contains(key, source) {
			key = "event"
			if row.Source != "windows/application" || row.Tier != wire.ViewTierNative {
				t.Errorf("event row %+v", row)
			}
		}
		if _, seen := index[key]; !seen {
			index[key] = i
		}
		if row.Record.Msg == "other warning" {
			t.Error("a program the reader may not read was shown")
		}
	}
	// Newest first: two, event, one; the crash is newest of all.
	if !(index["crash"] < index["app info two"] && index["app info two"] < index["event"] && index["event"] < index["app info one"]) {
		t.Fatalf("not interleaved by time: %v", index)
	}
	crash := rows[index["crash"]]
	if crash.Record.Level < wire.CrashLevel || crash.Record.Attrs["crash.kind"] != "panic" {
		t.Errorf("crash row %+v", crash)
	}
	if rows[index["app info two"]].Record.Attrs[logstore.AttrContext] != "before_error" {
		t.Errorf("the crash's context is not marked: %+v", rows[index["app info two"]].Record.Attrs)
	}

	// Filters: app, level and text.
	level := int64(logstore.LevelWarn)
	text := "INFO TWO"
	for name, sel := range map[string]wire.ViewSelection{
		"app":   {Programs: []string{app.Program}, Sources: []string{}, IncludeOA: true, Since: selection.Since},
		"level": {Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: selection.Since, MinLevel: &level},
		"text":  {Programs: []string{}, Sources: []string{"windows/application"}, IncludeOA: true, Since: selection.Since, Text: text},
		"other": {Programs: []string{other.Program}, Sources: []string{}, IncludeOA: true, Since: selection.Since},
	} {
		page, err := views.Read(sel, "", 256)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("%s: %+v %v", name, page.Outcome, err)
		}
		switch name {
		case "app":
			if !hasMsg(page.Rows, "app info one") || hasMsg(page.Rows, source+" first event") {
				t.Errorf("app filter: %d rows", len(page.Rows))
			}
		case "level":
			for _, row := range page.Rows {
				if row.Record.Level < level {
					t.Errorf("level filter kept %+v", row.Record)
				}
			}
		case "text":
			if len(page.Rows) != 1 || page.Rows[0].Record.Msg != "app info two" {
				t.Errorf("text filter: %+v", page.Rows)
			}
		case "other":
			if len(page.Rows) != 0 || len(page.Refused) != 1 || page.Refused[0] != other.Program {
				t.Errorf("a named unreadable program: rows %d, refused %v", len(page.Rows), page.Refused)
			}
		}
	}

	// Paging toward older rows returns every row once, to the end of the
	// selection: other programs may have added many Application log rows.
	seen := map[string]int{}
	cursor := ""
	for i := 0; ; i++ {
		if t.Context().Err() != nil {
			t.Fatal("the walk did not reach the end within the test's time")
		}
		page, err := views.Read(selection, cursor, 2)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("page %d: %+v %v", i, page.Outcome, err)
		}
		for _, row := range page.Rows {
			seen[row.Source+row.Record.Time+row.Record.Msg]++
		}
		if page.AtEnd {
			break
		}
		cursor = page.Next
	}
	for key, n := range seen {
		if n != 1 {
			t.Errorf("row %q returned %d times", key, n)
		}
	}
	for _, row := range rows {
		if seen[row.Source+row.Record.Time+row.Record.Msg] != 1 {
			t.Errorf("paging did not return the row %q of the one page", row.Record.Msg)
		}
	}

	// Following shows a new OA record and a new Event Log row.
	first, err := views.Read(selection, "", 1)
	if err != nil || first.Follow == "" {
		t.Fatalf("follow cursor: %v", err)
	}
	observer := wire.NewViewReaderClient(frameClient(ep))
	type result struct {
		page wire.ViewPage
		err  error
	}
	done := make(chan result, 1)
	wait := min(time.Until(viewTestEnd(t)), viewWaitMax)
	go func() {
		page, err := observer.Observe(selection, first.Follow, 256, wait.Milliseconds())
		done <- result{page, err}
	}()
	time.Sleep(100 * time.Millisecond)
	write(logstore.LevelInfo, "followed info", appEmitter)
	got := <-done
	if got.err != nil || got.page.Outcome != wire.ViewOutcomePage || !hasMsg(got.page.Rows, "followed info") {
		t.Fatalf("Observe: %+v %v", got.page, got.err)
	}
	follow := got.page.Follow
	reportTestEvents(t, source, source+" followed event")
	var event bool
	for deadline := viewTestEnd(t); !event && time.Now().Before(deadline); {
		page, err := observer.Observe(selection, follow, 256, 1000)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("Observe the Event Log: %+v %v", page.Outcome, err)
		}
		event = hasMsg(page.Rows, source+" followed event")
		follow = page.Follow
	}
	if !event {
		t.Error("following never showed the Event Log row")
	}

	// invalid: oa false with no sources, and another selection's cursor.
	if page, _ := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, Since: selection.Since}, "", 10); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("an empty selection: %s", page.Outcome)
	}
	if page, _ := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: selection.Since}, first.Next, 10); page.Outcome != wire.ViewOutcomeInvalid {
		t.Errorf("another selection's cursor: %s", page.Outcome)
	}
}

// viewTestEnd is when a wait on the view gives up: a twentieth before the
// test's own deadline, so the failure still names what it waited on.
func viewTestEnd(t *testing.T) time.Time {
	t.Helper()
	if end, ok := t.Deadline(); ok {
		return time.Now().Add(time.Until(end) * 19 / 20)
	}
	return time.Now().Add(10 * time.Minute) // go test -timeout=0
}

func hasMsg(rows []wire.ViewRow, part string) bool {
	for _, row := range rows {
		if strings.Contains(row.Record.Msg, part) {
			return true
		}
	}
	return false
}
