//go:build windows

package service

import (
	"archive/zip"
	"bytes"
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// engineLine is the caller text a stand-in engine printed.
const engineLine = "prompt: a purple cat on the moon"

// A provider writes each engine line as its own INFO record, the line under
// output.private, as engineproc.Log writes it through the slog bridge
// (KIT-P2, ruling 2026-11-24 engine output records). Another program holding
// an application-log@1 permit on the provider reads the record without the
// line through reader@1 Read, observer@1 Observe, reader@2 Read and
// ReadMemory, observer@2 Observe and view@1 Read; the person's own viewer
// reads the line. A debug package holds it only for the person's viewer
// with private_values set (LOG-P12).
func TestEngineOutputRecordsKeepTheLineForTheProviderAndThePerson(t *testing.T) {
	person := false
	policy := appPermit()
	policy.Person = func(context.Context, *identity.Peer) error {
		if person {
			return nil
		}
		return errNotPerson
	}
	sink, ep, account := tieredHost(t, policy)
	provider, err := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "modelhostd.exe"))
	if err != nil {
		t.Fatal(err)
	}
	emitter := logstore.Emitter{Version: 1, Account: account, Program: provider.Program, Key: provider.CapturedFileKey}
	out, err := logstore.WithEmitter(sink, emitter)
	if err != nil {
		t.Fatal(err)
	}
	slog.New(logging.NewHandler(storeSink{out}, &logging.Options{Program: "modelhostd"})).LogAttrs(context.Background(), slog.LevelInfo, "engine output",
		slog.String("output.stream", "stderr"), slog.String("output.program", `C:\engines\llama-server.exe`),
		slog.String("output.launch", "0123456789abcdef"), slog.String("output.pid", "4242"), slog.String("output.private", engineLine))
	waitRing(t, sink, 1)
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}

	reader := wire.NewApplicationHistoryReaderClient(frameClient(ep))
	observer := wire.NewApplicationHistoryObserverClient(frameClient(ep))
	whole := wire.NewHistoryReaderClient(frameClient(ep))
	wholeObserver := wire.NewHistoryObserverClient(frameClient(ep))
	views := wire.NewViewReaderClient(frameClient(ep))
	all := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionAllApps}
	since := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	read := func() map[string]wire.Record {
		t.Helper()
		got := map[string]wire.Record{}
		keep := func(path string, records []wire.Record) {
			for _, r := range records {
				if r.Msg == "engine output" {
					got[path] = r
				}
			}
		}
		memory, err := reader.ReadMemory(all, "", 256, 1<<20, false, 0)
		if err != nil || memory.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("ReadMemory %+v %v", memory.Outcome, err)
		}
		keep("reader@2 ReadMemory", memory.Records)
		disk, err := reader.Read(all, "", 256, 65536)
		if err != nil || disk.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("Read %+v %v", disk.Outcome, err)
		}
		keep("reader@2 Read", disk.Records)
		observed, err := observer.Observe(all, "", 256, 65536, 0)
		if err != nil || observed.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("Observe %+v %v", observed.Outcome, err)
		}
		keep("observer@2 Observe", observed.Records)
		page, err := whole.Read("", 256, 65536)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("reader@1 Read %+v %v", page.Outcome, err)
		}
		keep("reader@1 Read", page.Records)
		page, err = wholeObserver.Observe("", 256, 65536, 0)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observer@1 Observe %+v %v", page.Outcome, err)
		}
		keep("observer@1 Observe", page.Records)
		view, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since}, "", 64)
		if err != nil || view.Outcome != wire.ViewOutcomePage {
			t.Fatalf("view@1 Read %+v %v", view.Outcome, err)
		}
		for _, row := range view.Rows {
			if row.Record.Msg == "engine output" {
				got["view@1 Read"] = row.Record
			}
		}
		return got
	}
	paths := []string{"reader@2 ReadMemory", "reader@2 Read", "observer@2 Observe", "reader@1 Read", "observer@1 Observe", "view@1 Read"}

	got := read()
	for _, path := range paths {
		r, ok := got[path]
		if !ok {
			t.Fatalf("%s: no engine record", path)
		}
		if _, leaked := r.Attrs["output.private"]; leaked || r.Level != wire.LevelInfo || r.Attrs["output.stream"] != "stderr" ||
			r.Attrs["output.pid"] != "4242" || r.Attrs["output.launch"] != "0123456789abcdef" {
			t.Errorf("%s: another program read %+v", path, r)
		}
	}
	if page, _ := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since, Text: "purple cat"}, "", 64); len(page.Rows) != 0 {
		t.Errorf("view@1 text matched the hidden line: %+v", page.Rows)
	}
	until := time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
	request := wire.PackageRequest{Programs: []string{provider.Program}, Since: since, Until: until, Sources: []string{}}
	if packageHolds(t, ep, request, engineLine) {
		t.Error("another program's package holds the line")
	}
	request.PrivateValues = true
	if packageHolds(t, ep, request, engineLine) {
		t.Error("another program's package with private_values holds the line")
	}

	person = true
	got = read()
	for _, path := range paths {
		if got[path].Attrs["output.private"] != engineLine {
			t.Errorf("%s: the person's viewer lost the line: %+v", path, got[path])
		}
	}
	request.PrivateValues = false
	if packageHolds(t, ep, request, engineLine) {
		t.Error("the person's package without private_values holds the line")
	}
	request.PrivateValues = true
	if !packageHolds(t, ep, request, engineLine) {
		t.Error("the person's package with private_values lacks the line")
	}
}

// packageHolds reports whether the package request prepares holds text in
// any member.
func packageHolds(t *testing.T, ep string, request wire.PackageRequest, text string) bool {
	t.Helper()
	data := readPackage(t, ep, request)
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	sawRecord := false
	held := false
	for _, f := range z.File {
		r, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		sawRecord = sawRecord || f.Name == "records.ndjson" && bytes.Contains(b, []byte("engine output"))
		held = held || bytes.Contains(b, []byte(text))
	}
	if !sawRecord {
		t.Fatal("the package lacks the provider's engine record")
	}
	return held
}

// storeSink hands the generated writer's wire records to a store sink, decoded
// from their contract encoding as the sink service decodes a received record.
type storeSink struct{ logstore.Sink }

func (s storeSink) Write(r wire.Record) error {
	record, err := logstore.DecodeRecord(wire.Encode(&r))
	if err != nil {
		return err
	}
	return s.Sink.Write(record)
}
