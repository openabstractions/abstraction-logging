package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/go/testwait"
	"github.com/openabstractions/abstraction-identity/listen"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// The fixture secrets of stage L6 (designs/0.9.0/logging.md L6): a bearer
// token, provider API keys, a password attribute, the credentials IDL's
// secret field (credentials.thrift SecretValue.secret, secret="true") and a
// URL password.
var fixtureSecrets = []string{
	"eyJhbGciOiJIUzI1NiJ9fixturebearer",
	"sk-ant-api03-FIXTUREKEY0123456789abcdef",
	"hf_FixtureHuggingFaceTokenEXAMPLE0123",
	"hunter2-correct-horse",
	"c2VjcmV0LWJ5dGVzLWZpeHR1cmU=",
	"urlpassword42",
}

func fixtureRecords(now time.Time) []wire.Record {
	at := now.UTC().Format(time.RFC3339Nano)
	return []wire.Record{
		{Schema: 1, Time: at, Level: 0, Msg: "calling the API with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9fixturebearer"},
		{Schema: 1, Time: at, Level: 0, Msg: "configured", Attrs: map[string]string{"provider.note": "key sk-ant-api03-FIXTUREKEY0123456789abcdef in use", "db.password": "hunter2-correct-horse"}},
		{Schema: 1, Time: at, Level: 0, Msg: "credential read", Attrs: map[string]string{"secret": "c2VjcmV0LWJ5dGVzLWZpeHR1cmU=", "name": "huggingface"}},
		{Schema: 1, Time: at, Level: 8, Msg: "download failed for https://fixture:urlpassword42@example.invalid/model with token=hf_FixtureHuggingFaceTokenEXAMPLE0123"},
	}
}

// tieredHost serves a tiered store, as the runtime does, on a private endpoint.
func tieredHost(t *testing.T, policy ApplicationHistoryPolicy, setup ...func(*Host) error) (*logstore.FileSink, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "records.jsonl")
	sink, err := logstore.OpenTieredFileSink(path, logstore.ResolvedLogsRetention{MaxUse: ptr(int64(64 << 20))}, logstore.TierPolicy{BatchInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	ep := listen.Endpoint(fmt.Sprintf("log-redact-%d-%d", os.Getpid(), appTestID.Add(1)))
	if err := listen.CanEver(ep, listen.Program); err != nil {
		sink.Close()
		t.Skipf("this platform's socket endpoint cannot carry Program proof: %v", err)
	}
	h, err := Listen(ep, sink)
	if err != nil {
		sink.Close()
		t.Fatal(err)
	}
	if err = h.EnableApplicationHistoryPolicy(policy); err != nil {
		t.Fatal(err)
	}
	for _, configure := range setup {
		if err := configure(h); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		sink.Close()
	})
	account, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	return sink, ep, account.Uid
}

func ptr[T any](v T) *T { return &v }

func frameClient(ep string) listen.FrameClient {
	return listen.FrameClient{Endpoint: ep, Timeout: 5 * time.Second, MaxFrame: 2 << 20}
}

// waitingFrameClient carries a call that waits up to 30 s at the service.
func waitingFrameClient(ep string) listen.FrameClient {
	return listen.FrameClient{Endpoint: ep, Timeout: 35 * time.Second, MaxFrame: 2 << 20}
}

// testLogRecord is a record a writer sends through the generated sink@1
// client, with the writer's unverified self claim.
func testLogRecord(level int64, msg string) wire.Record {
	return wire.Record{Schema: 1, Time: wire.FormatTimestamp(time.Now()), Level: level, Msg: msg,
		Identity: []wire.Attestation{{By: "self", UID: -1, GID: -1, PID: -1}}}
}

// waitRing waits until the ring holds n records.
func waitRing(t *testing.T, s *logstore.FileSink, n int) []logstore.MemoryRecord {
	t.Helper()
	deadline := testwait.Deadline(t)
	for {
		page := s.ReadMemory(logstore.MemoryQuery{Limit: 256})
		if len(page.Records) >= n || time.Now().After(deadline) {
			return page.Records
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFixtureSecretsAbsentFromRingAndDisk(t *testing.T) {
	sink, ep, _ := tieredHost(t, appPermit())
	writer := wire.NewSinkClient(frameClient(ep))
	for _, rec := range fixtureRecords(time.Now()) {
		if err := writer.Write(rec); err != nil {
			t.Fatal(err)
		}
	}
	ring := waitRing(t, sink, 4)
	if len(ring) != 4 {
		t.Fatalf("ring holds %d records", len(ring))
	}
	var seen bytes.Buffer
	redactedKeys := map[string]bool{}
	for _, m := range ring {
		seen.Write(wire.Encode(&m.Record))
		for _, key := range strings.Split(m.Record.Attrs[logstore.AttrRedacted], ",") {
			redactedKeys[key] = true
		}
	}
	for _, key := range []string{"msg", "db.password", "provider.note", "secret"} {
		if !redactedKeys[key] {
			t.Errorf("%s not listed as redacted: %v", key, redactedKeys)
		}
	}
	assertNoSecret(t, "ring", seen.Bytes())

	// The ERROR persists with its context (LOG-S16), so every fixture record
	// reaches the disk; each stored file is scanned whole and decompressed.
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	stored, rows := storedBytes(t, filepath.Dir(sink.Path()))
	if rows < 4 {
		t.Fatalf("%d fixture rows on disk", rows)
	}
	assertNoSecret(t, "disk", stored)
}

// storedBytes is every file under dir, gzip members decompressed, and the
// count of stored rows.
func storedBytes(t *testing.T, dir string) ([]byte, int) {
	t.Helper()
	var all bytes.Buffer
	rows := 0
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		all.Write(raw)
		if strings.HasSuffix(path, ".gz") {
			z, err := gzip.NewReader(bytes.NewReader(raw))
			if err != nil {
				return err
			}
			plain, err := io.ReadAll(z)
			if err != nil {
				return err
			}
			all.Write(plain)
			rows += bytes.Count(plain, []byte(`"_oa_emitter"`))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return all.Bytes(), rows
}

func assertNoSecret(t *testing.T, where string, b []byte) {
	t.Helper()
	for _, secret := range fixtureSecrets {
		if bytes.Contains(b, []byte(secret)) {
			t.Errorf("%s holds fixture secret %q", where, secret)
		}
	}
}

// A private value reaches its emitter and the person's own log viewer, and
// no other reader, on every read path (LOG-P12): reader@1 Read, observer@1
// Observe, reader@2 Read, Observe, ReadAboutCaller and ReadMemory.
func TestPrivateValuesReachOnlyTheEmitterAndThePerson(t *testing.T) {
	person := false
	policy := appPermit()
	policy.Person = func(context.Context, *identity.Peer) error {
		if person {
			return nil
		}
		return errNotPerson
	}
	sink, ep, account := tieredHost(t, policy)
	engine, err := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "engine.exe"))
	if err != nil {
		t.Fatal(err)
	}
	engineEmitter := logstore.Emitter{Version: 1, Account: account, Program: engine.Program, Key: engine.CapturedFileKey}
	exit := logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "engine exit",
		Attrs: map[string]string{"code": "3", "crash.output.private": "the prompt was: a cat"}}
	if err := sink.AdmitAttributed(exit, engineEmitter); err != nil {
		t.Fatal(err)
	}
	// A record the runtime wrote about this caller, under the engine's
	// program, reaches the caller through ReadAboutCaller without its
	// private value.
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	about, err := logstore.WithEmitter(sink, engineEmitter)
	if err != nil {
		t.Fatal(err)
	}
	if about, err = logstore.AboutCaller(about, self); err != nil {
		t.Fatal(err)
	}
	if err := about.Write(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelInfo, Msg: "about the caller",
		Attrs: map[string]string{"prompt.private": "the prompt was: a cat"}}); err != nil {
		t.Fatal(err)
	}
	// The caller's own private value arrives through Go's slog bridge as a
	// provider's engine exit does (engineproc Exit.Log).
	handler := logging.NewHandler(wire.NewSinkClient(frameClient(ep)), nil)
	slog.New(handler).LogAttrs(context.Background(), slog.LevelWarn, "own", slog.String("note.private", "mine"))
	waitRing(t, sink, 3)
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	reader := wire.NewApplicationHistoryReaderClient(frameClient(ep))
	observer := wire.NewApplicationHistoryObserverClient(frameClient(ep))
	whole := wire.NewHistoryReaderClient(frameClient(ep))
	wholeObserver := wire.NewHistoryObserverClient(frameClient(ep))
	all := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionAllApps}
	read := func() map[string]wire.Record {
		out := map[string]wire.Record{}
		add := func(path string, records []wire.Record) {
			for _, r := range records {
				out[path+" "+r.Msg] = r
			}
		}
		memory, err := reader.ReadMemory(all, "", 256, 1<<20, false, 0)
		if err != nil || memory.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("ReadMemory %+v %v", memory.Outcome, err)
		}
		add("memory", memory.Records)
		disk, err := reader.Read(all, "", 256, 65536)
		if err != nil || disk.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("Read %+v %v", disk.Outcome, err)
		}
		add("disk", disk.Records)
		observed, err := observer.Observe(all, "", 256, 65536, 0)
		if err != nil || observed.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("Observe %+v %v", observed.Outcome, err)
		}
		add("observe", observed.Records)
		mine, err := reader.ReadAboutCaller(time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano), "", 256, 65536)
		if err != nil || mine.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("ReadAboutCaller %+v %v", mine.Outcome, err)
		}
		add("about", mine.Records)
		page, err := whole.Read("", 256, 65536)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("reader@1 Read %+v %v", page.Outcome, err)
		}
		add("whole", page.Records)
		page, err = wholeObserver.Observe("", 256, 65536, 0)
		if err != nil || page.Outcome != wire.PageOutcomePage {
			t.Fatalf("observer@1 Observe %+v %v", page.Outcome, err)
		}
		add("wholeObserve", page.Records)
		return out
	}
	got := read()
	for _, where := range []string{"memory", "disk", "observe", "whole", "wholeObserve"} {
		if _, leaked := got[where+" engine exit"].Attrs["crash.output.private"]; leaked || got[where+" engine exit"].Attrs["code"] != "3" {
			t.Errorf("%s: another program's private value reached this reader: %+v", where, got[where+" engine exit"])
		}
	}
	for _, where := range []string{"memory", "disk", "observe"} {
		if got[where+" own"].Attrs["note.private"] != "mine" {
			t.Errorf("%s: the emitter lost its own private value: %+v", where, got[where+" own"])
		}
	}
	if r, ok := got["about about the caller"]; !ok || r.Attrs["prompt.private"] != "" {
		t.Errorf("ReadAboutCaller: %v %+v", ok, r)
	}
	person = true
	got = read()
	for _, where := range []string{"memory", "disk", "observe", "whole", "wholeObserve"} {
		if got[where+" engine exit"].Attrs["crash.output.private"] != "the prompt was: a cat" {
			t.Errorf("%s: the person's viewer lost a private value: %+v", where, got[where+" engine exit"])
		}
	}
}

// A record over the service's text bound is cut, marked and redacted: no
// secret survives at the cut, and redaction's work stays bounded.
func TestOversizedRecordIsCutBeforeRedaction(t *testing.T) {
	sink, ep, _ := tieredHost(t, appPermit())
	msg := strings.Repeat("x", 15<<10) + " password=hunter2-correct-horse " + strings.Repeat("y", 800<<10)
	if err := wire.NewSinkClient(frameClient(ep)).Write(wire.Record{Schema: 1, Time: time.Now().UTC().Format(time.RFC3339Nano), Level: 8, Msg: msg}); err != nil {
		t.Fatal(err)
	}
	ring := waitRing(t, sink, 1)
	if len(ring) != 1 || len(ring[0].Record.Msg) > recordTextBytes || ring[0].Record.Attrs["logging.truncated"] != "true" || strings.Contains(ring[0].Record.Msg, "hunter2") {
		t.Fatalf("ring record: %d bytes, attrs %v", len(ring[0].Record.Msg), ring[0].Record.Attrs)
	}
}

// tieredSourceHost is tieredHost with the platform's native sources, every
// source permitted.
func tieredSourceHost(t *testing.T, policy ApplicationHistoryPolicy) (*logstore.FileSink, string, string) {
	return tieredHost(t, policy, func(h *Host) error {
		return h.EnableSourceReader(NativeSourceAdapters(), func(context.Context, *identity.Peer, string, string) error { return nil })
	})
}
