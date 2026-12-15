//go:build windows

package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/go/testwait"
	"golang.org/x/sys/windows"
)

type fixtureWindowsLog struct {
	outputs map[string][]string
	errs    map[string]error
	calls   []string
	// format is the publisher's message of an event's XML, as
	// EvtFormatMessage gives it; nil formats none and reports nothing.
	format func(xml string) (string, error)
	// every answers a query no outputs key names; truncated reports the
	// size bound stopped every query.
	every     []string
	truncated bool
}

func windowsLogKey(channel, xpath string, count int, reverse bool) string {
	return fmt.Sprintf("%s|%s|%d|%t", channel, xpath, count, reverse)
}

func (l *fixtureWindowsLog) available() error { return nil }

func (l *fixtureWindowsLog) query(_ context.Context, channel, xpath string, count int, reverse bool, _ int) ([]renderedEvent, bool, error) {
	key := windowsLogKey(channel, xpath, count, reverse)
	l.calls = append(l.calls, key)
	var events []renderedEvent
	texts, named := l.outputs[key]
	if !named {
		texts = l.every
	}
	for _, text := range texts {
		event := renderedEvent{xml: text}
		if l.format != nil {
			event.message, event.formatErr = l.format(text)
		}
		events = append(events, event)
	}
	return events, l.truncated, l.errs[key]
}

func windowsEventAt(id int, at, message string) string {
	return fmt.Sprintf(`<Event xmlns="http://schemas.microsoft.com/win/2004/08/events/event"><System><Provider Name="fixture-provider"/><EventID>7</EventID><Level>3</Level><Task>9</Task><TimeCreated SystemTime="%s"/><EventRecordID>%d</EventRecordID><Channel>Application</Channel><Execution ProcessID="42"/><Security UserID="S-1-fixture"/></System><EventData><Data Name="Message">%s</Data><Data Name="ApiToken">hidden</Data></EventData></Event>`, at, id, message)
}

func windowsEventFixture(id int, message string) string {
	return windowsEventAt(id, "2026-09-29T10:11:12.0000000Z", message)
}

func TestWindowsEventSourceUsesFixedChannelBoundAndAnchor(t *testing.T) {
	log := &fixtureWindowsLog{outputs: map[string][]string{}}
	source := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	log.outputs[windowsLogKey("Application", "", 2, false)] = []string{windowsEventFixture(1, "one"), windowsEventFixture(2, "two")}
	page, err := source.Read(context.Background(), "", 1, 65536)
	if err != nil || page.Outcome.String() != "page" || len(page.Entries) != 1 || page.Entries[0].Record.Msg != "Windows event 7: one hidden" || page.AtEnd {
		t.Fatalf("first page %+v, %v", page, err)
	}
	if _, kept := page.Entries[0].Record.Attrs["EVENT_DATA.ApiToken"]; kept {
		t.Fatalf("a secret-bearing field survived: %v", page.Entries[0].Record.Attrs)
	}
	id, hash, err := decodeWindowsEventCursor(page.Next)
	if err != nil || id != 1 || len(hash) != 64 {
		t.Fatalf("cursor %q: %d %q %v", page.Next, id, hash, err)
	}
	log.outputs[windowsLogKey("Application", "*[System[EventRecordID=1]]", 1, false)] = []string{windowsEventFixture(1, "one")}
	log.outputs[windowsLogKey("Application", "*[System[EventRecordID>1]]", 2, false)] = []string{windowsEventFixture(2, "two")}
	page, err = source.Read(context.Background(), page.Next, 1, 65536)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Record.Msg != "Windows event 7: two hidden" || !page.AtEnd {
		t.Fatalf("continued page %+v, %v", page, err)
	}
	if log.calls[0] != windowsLogKey("Application", "", 2, false) {
		t.Fatalf("untrusted query on initial read: %v", log.calls[0])
	}
}

// An event row reads as Event Viewer shows it: the message its publisher's
// resources format. A publisher without message resources keeps the plain
// form and writes one line, however many of its events are read.
func TestWindowsEventRowsUsePublisherMessageOrPlainFormWithOneLine(t *testing.T) {
	log := &fixtureWindowsLog{outputs: map[string][]string{}}
	var lines []string
	source := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	source.setReport(func(err error) { lines = append(lines, err.Error()) })
	key := windowsLogKey("Application", "", 3, false)
	log.outputs[key] = []string{windowsEventFixture(1, "one"), windowsEventFixture(2, "two")}
	log.format = func(text string) (string, error) {
		if strings.Contains(text, ">one<") {
			return "The fixture service started.\nIt listens on one port.", nil
		}
		return "The fixture service stopped.", nil
	}
	page, err := source.Read(context.Background(), "", 2, 65536)
	if err != nil || len(page.Entries) != 2 || page.Entries[0].Record.Msg != "The fixture service started.\nIt listens on one port." || page.Entries[1].Record.Msg != "The fixture service stopped." {
		t.Fatalf("formatted page %+v, %v", page, err)
	}
	if _, kept := page.Entries[0].Record.Attrs["EVENT_DATA.ApiToken"]; kept || page.Entries[0].Record.Attrs["EVENT_DATA.Message"] != "one" {
		t.Fatalf("formatted row attributes %v", page.Entries[0].Record.Attrs)
	}
	if len(lines) != 0 {
		t.Fatalf("a formatted read wrote lines: %v", lines)
	}
	log.format = func(string) (string, error) {
		return "", errors.New("EvtOpenPublisherMetadata: The system cannot find the file specified.")
	}
	for range 2 {
		page, err = source.Read(context.Background(), "", 2, 65536)
		if err != nil || len(page.Entries) != 2 || page.Entries[0].Record.Msg != "Windows event 7: one hidden" || page.Entries[1].Record.Msg != "Windows event 7: two hidden" {
			t.Fatalf("plain page %+v, %v", page, err)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], `"fixture-provider"`) || !strings.Contains(lines[0], "windows/application") {
		t.Fatalf("missing message resources wrote %q", lines)
	}
}

// TestWindowsEventLogAPIFormatsSystemMessages reads the newest System events
// through the Event Log API: the services Windows ships register message
// resources, and their rows carry the formatted message.
func TestWindowsEventLogAPIFormatsSystemMessages(t *testing.T) {
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	events, _, err := wevtapiEventLog{}.query(ctx, "System", "", 200, true, nativeCommandOutputLimit)
	if err != nil {
		t.Fatal(err)
	}
	source := &windowsEventSource{id: "windows/system", channel: "System", log: wevtapiEventLog{}}
	formatted := 0
	for _, event := range events {
		if event.message == "" {
			continue
		}
		formatted++
		var item windowsEvent
		if err := xml.Unmarshal([]byte(event.xml), &item); err != nil {
			t.Fatal(err)
		}
		item.Message = event.message
		entry, err := item.sourceEntry()
		if err != nil || entry.Record.Msg != event.message || strings.Contains(entry.Record.Msg, "\r") || strings.HasPrefix(entry.Record.Msg, "Windows event ") {
			t.Fatalf("formatted row %q from %q, %v", entry.Record.Msg, event.message, err)
		}
	}
	if len(events) > 0 && formatted == 0 {
		t.Fatalf("none of the %d newest System events was formatted; first: %+v", len(events), events[0])
	}
	if _, cut, err := source.readWindow(ctx, time.Now().Add(-time.Hour), time.Now(), true, 10); err != nil || cut {
		t.Fatalf("a small window read %v, cut %t", err, cut)
	}
}

func TestWindowsCurrentCursorUsesNewestSingleEventOrEmptyBaseline(t *testing.T) {
	log := &fixtureWindowsLog{outputs: map[string][]string{}}
	source := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	key := windowsLogKey("Application", "", 1, true)
	log.outputs[key] = []string{windowsEventFixture(37, "latest")}
	cursor, err := source.CurrentCursor(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := decodeWindowsEventCursor(cursor)
	if err != nil || id != 37 {
		t.Fatalf("current cursor %q, id %d, err %v", cursor, id, err)
	}
	if len(log.calls) != 1 || log.calls[0] != key {
		t.Fatalf("current position query was not reverse and bounded: %v", log.calls)
	}
	log.outputs[key] = nil
	empty, err := source.CurrentCursor(context.Background())
	if err != nil || empty != "" {
		t.Fatalf("empty current cursor %q, %v", empty, err)
	}
}

func TestWindowsChangedOrLostAnchorGaps(t *testing.T) {
	var item windowsEvent
	if err := xml.Unmarshal([]byte(windowsEventFixture(3, "x")), &item); err != nil {
		t.Fatal(err)
	}
	cursor := item.cursor()
	log := &fixtureWindowsLog{outputs: map[string][]string{}}
	source := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	anchor := windowsLogKey("Application", "*[System[EventRecordID=3]]", 1, false)
	log.outputs[anchor] = []string{windowsEventFixture(3, "changed")}
	page, err := source.Read(context.Background(), cursor, 1, 65536)
	if err != nil || page.Outcome.String() != "gap" || len(page.Entries) != 0 {
		t.Fatalf("changed anchor %+v, %v", page, err)
	}
	log.outputs[anchor] = nil
	page, err = source.Read(context.Background(), cursor, 1, 65536)
	if err != nil || page.Outcome.String() != "gap" {
		t.Fatalf("lost anchor %+v, %v", page, err)
	}
	log.outputs[anchor] = []string{"<Event><System>"}
	if page, err := source.Read(context.Background(), "", 1, 65536); err != nil || page.Outcome.String() != "page" {
		t.Fatalf("empty channel %+v, %v", page, err)
	}
	log.outputs[windowsLogKey("Application", "", 2, false)] = []string{"<Event><System>"}
	if page, err := source.Read(context.Background(), "", 1, 65536); err != nil || page.Outcome.String() != "corrupt" {
		t.Fatalf("malformed event %+v, %v", page, err)
	}
}

func TestWindowsReadWindowQueriesTimeCreatedAndKeepsExactBounds(t *testing.T) {
	log := &fixtureWindowsLog{outputs: map[string][]string{}}
	source := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	from := time.Date(2026, 9, 29, 10, 0, 0, 500_100_000, time.UTC)
	to := time.Date(2026, 9, 29, 11, 0, 0, 0, time.UTC)
	key := windowsLogKey("Application", "*[System[TimeCreated[@SystemTime>='2026-09-29T10:00:00.500Z' and @SystemTime<='2026-09-29T11:00:00.000Z']]]", 18, true)
	log.outputs[key] = []string{
		windowsEventAt(9, "2026-09-29T10:59:00.0000000Z", "newest"),
		windowsEventAt(8, "2026-09-29T10:30:00.0000000Z", "middle"),
		windowsEventAt(7, "2026-09-29T10:00:00.5000500Z", "before the window"),
	}
	entries, _, err := source.readWindow(context.Background(), from, to, true, 2)
	if err != nil || len(entries) != 2 || entries[0].Record.Msg != "Windows event 7: newest hidden" || entries[1].Record.Msg != "Windows event 7: middle hidden" {
		t.Fatalf("window %+v, %v (calls %v)", entries, err, log.calls)
	}
	if _, kept := entries[0].Record.Attrs["EVENT_DATA.ApiToken"]; kept {
		t.Fatalf("a secret-bearing field survived: %v", entries[0].Record.Attrs)
	}
	entries, _, err = source.readWindow(context.Background(), from, to, true, 3)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unqueried window %+v, %v", entries, err)
	}
	log.outputs[windowsLogKey("Application", strings.Split(key, "|")[1], 19, true)] = log.outputs[key]
	entries, _, err = source.readWindow(context.Background(), from, to, true, 3)
	if err != nil || len(entries) != 2 {
		t.Fatalf("an entry before the window was kept: %+v, %v", entries, err)
	}
	for _, bad := range []struct {
		from, to time.Time
		limit    int
	}{{from, to, 0}, {from, to, 10001}, {to, from, 1}, {time.Time{}, to, 1}} {
		if _, _, err := source.readWindow(context.Background(), bad.from, bad.to, false, bad.limit); err == nil {
			t.Fatalf("accepted window %+v", bad)
		}
	}
	log.errs = map[string]error{windowsLogKey("Application", strings.Split(key, "|")[1], 18, true): fmt.Errorf("%w: EvtQuery", ErrSourcePermissionDenied)}
	if _, _, err := source.readWindow(context.Background(), from, to, true, 2); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("denial %v", err)
	}
}

func TestWindowsNativeCommandResolvesNoProgram(t *testing.T) {
	decoyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(decoyDir, "wevtutil.exe"), []byte("decoy"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", decoyDir)
	if got, err := nativeCommandPath("wevtutil.exe"); err == nil || got != "" {
		t.Fatalf("native command path %q, %v", got, err)
	}
}

// reportTestEvents writes messages to the Application log under source, a
// name that is never registered, and closes the handle.
func reportTestEvents(t *testing.T, source string, messages ...string) {
	t.Helper()
	name, err := windows.UTF16PtrFromString(source)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.RegisterEventSource(nil, name)
	if err != nil {
		t.Fatalf("RegisterEventSource: %v", err)
	}
	defer windows.DeregisterEventSource(handle)
	for i, message := range messages {
		text, err := windows.UTF16PtrFromString(message)
		if err != nil {
			t.Fatal(err)
		}
		if err := windows.ReportEvent(handle, windows.EVENTLOG_INFORMATION_TYPE, 0, uint32(1000+i), 0, 1, 0, &text, nil); err != nil {
			t.Fatalf("ReportEvent: %v", err)
		}
	}
}

func ownEvents(entries []SourceEntry, source string) []string {
	var messages []string
	for _, entry := range entries {
		if entry.Producer != nil && entry.Producer.Provider == source {
			messages = append(messages, entry.Record.Attrs["EVENT_DATA.0"])
		}
	}
	return messages
}

// TestWindowsEventLogAPIReadsWrittenEventsByWindowAndCursor writes three
// Application events under an unregistered test source and reads them back
// through the Event Log API by window, in both directions, and by cursor.
func TestWindowsEventLogAPIReadsWrittenEventsByWindowAndCursor(t *testing.T) {
	nonce := make([]byte, 6)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	name := "OATestLogNative" + hex.EncodeToString(nonce)
	source := nativePlatformSourceAdapters(nil)["windows/application"].(*windowsEventSource)
	var lines []string
	source.setReport(func(err error) { lines = append(lines, err.Error()) })
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	if descriptor, err := source.Describe(ctx); err != nil || descriptor.Availability.String() != "available" {
		t.Fatalf("descriptor %+v, %v", descriptor, err)
	}
	baseline, err := source.CurrentCursor(ctx)
	if err != nil {
		t.Fatal(err)
	}
	from := time.Now().Add(-2 * time.Second)
	want := []string{name + " first", name + " second", name + " third"}
	reportTestEvents(t, name, want...)
	to := time.Now().Add(2 * time.Second)

	var newest []string
	for attempt := 0; attempt < 50; attempt++ {
		entries, _, err := source.readWindow(ctx, from, to, true, 10000)
		if err != nil {
			t.Fatal(err)
		}
		if newest = ownEvents(entries, name); len(newest) == 3 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if strings.Join(newest, ",") != strings.Join([]string{want[2], want[1], want[0]}, ",") {
		t.Fatalf("newest-first window %v", newest)
	}
	entries, _, err := source.readWindow(ctx, from, to, false, 10000)
	if err != nil {
		t.Fatal(err)
	}
	if got := ownEvents(entries, name); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("oldest-first window %v", got)
	}
	for _, entry := range entries {
		if entry.Producer != nil && entry.Producer.Provider == name && (entry.Record.Attrs["CHANNEL"] != "Application" || entry.Record.Time == "") {
			t.Fatalf("normalized entry %+v", entry)
		}
		// An unregistered source has no message resources: the plain form.
		if entry.Producer != nil && entry.Producer.Provider == name && !strings.HasPrefix(entry.Record.Msg, "Windows event 100") {
			t.Fatalf("unregistered source's row %q", entry.Record.Msg)
		}
	}
	reported := 0
	for _, line := range lines {
		if strings.Contains(line, name) {
			reported++
		}
	}
	if reported != 1 {
		t.Fatalf("missing message resources of %s wrote %d lines: %q", name, reported, lines)
	}
	early, _, err := source.readWindow(ctx, from.Add(-time.Hour), from.Add(-time.Hour+time.Second), true, 10)
	if err != nil || len(ownEvents(early, name)) != 0 {
		t.Fatalf("an earlier window returned the test events: %v %v", early, err)
	}

	var read []string
	cursor := baseline
	for page := 0; page < 1000; page++ {
		result, err := source.Read(ctx, cursor, 64, 65536)
		if err != nil || result.Outcome.String() != "page" {
			t.Fatalf("read from baseline %+v, %v", result, err)
		}
		read = append(read, ownEvents(result.Entries, name)...)
		cursor = result.Next
		if result.AtEnd {
			break
		}
	}
	if strings.Join(read, ",") != strings.Join(want, ",") {
		t.Fatalf("cursor read %v", read)
	}
}

// TestWindowsSecurityChannelDenialIsPermissionDenied: an unelevated read of
// the Security channel through the API reports ErrSourcePermissionDenied.
func TestWindowsSecurityChannelDenialIsPermissionDenied(t *testing.T) {
	if windows.GetCurrentProcessToken().IsElevated() {
		t.Skip("elevated: the Security channel is readable")
	}
	source := nativePlatformSourceAdapters(nil)["windows/security"].(*windowsEventSource)
	ctx := context.Background()
	if _, err := source.Read(ctx, "", 1, 65536); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("Read: %v", err)
	}
	if _, _, err := source.readWindow(ctx, time.Now().Add(-time.Minute), time.Now(), true, 1); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("readWindow: %v", err)
	}
	if _, err := source.CurrentCursor(ctx); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("CurrentCursor: %v", err)
	}
}
