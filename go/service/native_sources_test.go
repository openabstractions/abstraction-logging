package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/go/testwait"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func TestCappedOutputBoundsRetainedNativeCommandOutput(t *testing.T) {
	buffer := &cappedOutput{limit: 5}
	if n, err := buffer.Write([]byte("abcd")); n != 4 || err != nil {
		t.Fatalf("first write %d, %v", n, err)
	}
	if n, err := buffer.Write([]byte("efgh")); n != 4 || err != nil {
		t.Fatalf("overflow write %d, %v", n, err)
	}
	if !buffer.exceeded || !bytes.Equal(buffer.Bytes(), []byte("abcde")) {
		t.Fatalf("retained output %q, exceeded=%t", buffer.Bytes(), buffer.exceeded)
	}
}

func TestBoundedNativePageHonorsEncodedBytesAndCursor(t *testing.T) {
	first := SourceEntry{Record: wire.Record{Schema: 1, Time: "2026-09-29T10:11:12Z", Msg: "first"}}
	second := SourceEntry{Record: wire.Record{Schema: 1, Time: "2026-09-29T10:11:13Z", Msg: "second"}}
	firstRecord := sourceRecord("linux/system-journal", first)
	firstBytes := sourceRecordSize(&firstRecord)
	page := boundedNativePage("linux/system-journal", []nativeSourceEntry{
		{entry: first, cursor: "c1"}, {entry: second, cursor: "c2"},
	}, "old", 2, firstBytes)
	if page.Outcome != wire.PageOutcomePage || len(page.Entries) != 1 || page.Next != "c1" || page.AtEnd {
		t.Fatalf("bounded page %+v", page)
	}
	large := boundedNativePage("linux/system-journal", []nativeSourceEntry{{entry: first, cursor: "c1"}}, "old", 2, 1)
	if large.Outcome != wire.PageOutcomeRecordTooLarge || len(large.Entries) != 0 || large.Next != "old" {
		t.Fatalf("oversized first entry %+v", large)
	}
}

func TestNativeSourceRegistryKeepsAllStableIDs(t *testing.T) {
	adapters := NativeSourceAdapters()
	service, err := NewSourceService(adapters...)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"linux/system-journal", "linux/user-journal", "macos/oslog", "windows/application", "windows/security", "windows/system"}
	got := service.IDs()
	if len(got) != len(want) {
		t.Fatalf("source catalogue IDs %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("source catalogue IDs %v, want %v", got, want)
		}
	}
}

// TestNativeCommandHelperWritesForever is the child of
// TestRunNativeCommandStopsAtOutputBound; it runs only with its variable set.
func TestNativeCommandHelperWritesForever(t *testing.T) {
	if os.Getenv("OA_TEST_NATIVE_WRITE_FOREVER") != "1" {
		t.Skip("helper process only")
	}
	line := bytes.Repeat([]byte("x"), 1023)
	line = append(line, '\n')
	for {
		if _, err := os.Stdout.Write(line); err != nil {
			os.Exit(0)
		}
	}
}

// TestRunNativeCommandStopsAtOutputBound: a native command that writes past
// the bound is stopped, and its complete leading lines come back with
// errNativeOutputLimit.
func TestRunNativeCommandStopsAtOutputBound(t *testing.T) {
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	started := time.Now()
	env := append(os.Environ(), "OA_TEST_NATIVE_WRITE_FOREVER=1")
	output, err := runNativeCommand(ctx, env, os.Args[0], "-test.run=^TestNativeCommandHelperWritesForever$")
	if !errors.Is(err, errNativeOutputLimit) || len(output) != nativeCommandOutputLimit {
		t.Fatalf("output %d bytes, %v", len(output), err)
	}
	if ctx.Err() != nil || time.Since(started) > 30*time.Second {
		t.Fatalf("the command was not stopped at the bound (%v)", time.Since(started))
	}
	lines := completeLines(output)
	if len(lines) != nativeCommandOutputLimit/1024*1024 || lines[len(lines)-1] != '\n' {
		t.Fatalf("complete lines %d bytes", len(lines))
	}
}

func TestSourceServiceRepairsNativeRecordsBeforeSizing(t *testing.T) {
	fixture := &sourceFixture{id: "windows/application", entries: []SourceEntry{{
		Record: wire.Record{Schema: 1, Time: "not a native time", Msg: "bad \xff text", Job: "\xfe",
			Attrs: map[string]string{"key\xff": "value\xc3", "api_token": "hidden"}},
		Producer: &wire.ProducerClaim{Program: "app\xff", Exe: "C:/app\xfe.exe"},
	}, {
		Record: wire.Record{Schema: 1, Time: "10000-01-01T00:00:00Z", Msg: "late"},
	}}}
	service, err := NewSourceService(fixture)
	if err != nil {
		t.Fatal(err)
	}
	page, err := service.Read(context.Background(), fixture.id, "", 2, 65536)
	if err != nil || page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) != 2 {
		t.Fatalf("repaired page %+v, %v", page, err)
	}
	first := page.Records[0]
	if first.Record.Msg != "bad \uFFFD text" || first.Record.Job != "\uFFFD" || first.Record.Time != "0001-01-01T00:00:00.000000Z" ||
		first.Record.Attrs["key\uFFFD"] != "value\uFFFD" || len(first.Record.Attrs) != 1 || first.Producer.Program != "app\uFFFD" || first.Producer.Exe != "C:/app\uFFFD.exe" {
		t.Fatalf("first record not repaired: %+v %+v", first.Record, first.Producer)
	}
	if page.Records[1].Record.Time != "9999-12-31T23:59:59.999999Z" && page.Records[1].Record.Time != "0001-01-01T00:00:00.000000Z" {
		t.Fatalf("out-of-range time kept: %q", page.Records[1].Record.Time)
	}
	for _, record := range page.Records {
		encoded := wire.EncodeSourceRecord(&record)
		if _, err := wire.DecodeSourceRecord(encoded); err != nil {
			t.Fatalf("repaired record does not decode: %v", err)
		}
	}
	encodedPage := wire.EncodeSourcePage(&page)
	if _, err := wire.DecodeSourcePage(encodedPage); err != nil {
		t.Fatalf("repaired page does not decode: %v", err)
	}
}
