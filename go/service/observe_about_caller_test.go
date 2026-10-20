package service

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// reader@2 ObserveAboutCaller (rulings 2026-11-24 generated-only-2, 5): a
// record about the caller written 1 s into a 5 s wait is returned by that
// call, and an empty wait returns at its end with the end cursor.
func TestObserveAboutCallerWaitsForTheCallersRecord(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	sink, ep, _, account := applicationTestHostAt(t, appPermit())
	runtimeProgram := filepath.Join(t.TempDir(), "runtime")
	if err := os.WriteFile(runtimeProgram, []byte("runtime"), 0o600); err != nil {
		t.Fatal(err)
	}
	resource, err := logstore.PrepareApplicationResource(runtimeProgram)
	if err != nil {
		t.Fatal(err)
	}
	runtimeWriter, err := logstore.WithEmitter(sink, logstore.Emitter{Version: 1, Account: account, Program: resource.Program, Key: resource.CapturedFileKey})
	if err != nil {
		t.Fatal(err)
	}
	aboutSelf, err := logstore.AboutCaller(runtimeWriter, self)
	if err != nil {
		t.Fatal(err)
	}
	reader := wire.NewApplicationHistoryReaderClient(listen.FrameClient{Endpoint: ep}.WithDefaults(35*time.Second, 1<<20))
	since := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	first, err := reader.ObserveAboutCaller(since, "", 16, 65536, 0)
	if err != nil || first.Outcome != wire.HistoryPageOutcomePage || len(first.Records) != 0 || !first.AtEnd || first.Next == "" {
		t.Fatalf("empty start: %+v %v", first, err)
	}
	written := make(chan error, 1)
	go func() {
		time.Sleep(time.Second)
		written <- aboutSelf.Write(appRecord("about me, during the wait"))
	}()
	start := time.Now()
	page, err := reader.ObserveAboutCaller(since, first.Next, 16, 65536, 5000)
	elapsed := time.Since(start)
	if werr := <-written; werr != nil {
		t.Fatal(werr)
	}
	if err != nil || page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) != 1 || page.Records[0].Msg != "about me, during the wait" {
		t.Fatalf("waited page: %+v %v", page, err)
	}
	if elapsed >= 4500*time.Millisecond {
		t.Fatalf("the record written at 1 s returned after %v", elapsed)
	}
	start = time.Now()
	empty, err := reader.ObserveAboutCaller(since, page.Next, 16, 65536, 1000)
	elapsed = time.Since(start)
	if err != nil || empty.Outcome != wire.HistoryPageOutcomePage || len(empty.Records) != 0 || !empty.AtEnd || empty.Next == "" {
		t.Fatalf("empty wait: %+v %v", empty, err)
	}
	if elapsed < 900*time.Millisecond {
		t.Fatalf("an empty 1 s wait returned after %v", elapsed)
	}
	// The generated client refuses a wait over its range before sending.
	if bad, err := reader.ObserveAboutCaller(since, "", 16, 65536, 30001); err == nil && bad.Outcome != wire.HistoryPageOutcomeInvalid {
		t.Fatalf("wait over 30000: %+v", bad)
	}
}
