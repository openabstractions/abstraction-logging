package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// A caller the runtime-records admission admits reads the runtime's popup
// records through reader@2 Read, ReadMemory and view@1, newest first and
// without private values. A caller it refuses reads not_permitted, and the
// person's block refuses even a caller an application-log rule admits.
func TestRuntimeLogAdmissionReadsPopupsNewestFirst(t *testing.T) {
	runtimeAdmits, ruleAdmits := error(errNotPerson), false
	policy := ApplicationHistoryPolicy{Fits: func(*identity.Peer, ApplicationHistoryQuery) bool { return true }}
	policy.Check = func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if !ruleAdmits {
			return nil, errors.New("not granted")
		}
		return make([]bool, len(q.Emitters)), nil
	}
	runtimeProgram := filepath.Join(t.TempDir(), "oa.exe")
	runtimeTarget, err := logstore.PrepareApplicationResource(runtimeProgram)
	if err != nil {
		t.Fatal(err)
	}
	policy.RuntimeTargets = func(context.Context) []wire.ApplicationLogResource {
		return []wire.ApplicationLogResource{runtimeTarget}
	}
	policy.Runtime = func(context.Context, *identity.Peer) error { return runtimeAdmits }
	sink, ep, account := tieredHost(t, policy)
	emitter := logstore.Emitter{Version: 1, Account: account, Program: runtimeTarget.Program, Key: runtimeTarget.CapturedFileKey}
	now := time.Now()
	for i, msg := range []string{"asks.popup.shown", "rights.decision", "asks.popup.resolved"} {
		record := logstore.Record{Schema: 1, Time: logstore.At(now.Add(time.Duration(i-3) * time.Second)), Level: logstore.LevelInfo, Msg: msg,
			Attrs: map[string]string{"popup.app": "Claude", "answer.private": "the person's note"}}
		if err := sink.AdmitAttributed(record, emitter); err != nil {
			t.Fatal(err)
		}
	}
	waitRing(t, sink, 3)
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	reader := wire.NewApplicationHistoryReaderClient(frameClient(ep))
	view := wire.NewViewReaderClient(frameClient(ep))
	target := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionOneApp, Program: runtimeProgram}
	outcomes := func() (wire.HistoryPageOutcome, wire.HistoryPageOutcome) {
		disk, err := reader.Read(target, "", 256, 65536)
		if err != nil {
			t.Fatal(err)
		}
		memory, err := reader.ReadMemory(target, "", 256, 1<<20, false, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, records := range [][]wire.Record{disk.Records, memory.Records} {
			for _, r := range records {
				if _, leaked := r.Attrs["answer.private"]; leaked {
					t.Errorf("a private value reached the reader: %+v", r)
				}
			}
		}
		return disk.Outcome, memory.Outcome
	}
	if disk, memory := outcomes(); disk != wire.HistoryPageOutcomeNotPermitted || memory != wire.HistoryPageOutcomeNotPermitted {
		t.Fatalf("an unadmitted caller read %v and %v", disk, memory)
	}

	runtimeAdmits = nil
	if disk, memory := outcomes(); disk != wire.HistoryPageOutcomePage || memory != wire.HistoryPageOutcomePage {
		t.Fatalf("an admitted caller read %v and %v", disk, memory)
	}
	page, err := view.Read(wire.ViewSelection{Programs: []string{runtimeProgram}, IncludeOA: true, Text: "asks.popup",
		Since: now.Add(-time.Hour).UTC().Format(time.RFC3339Nano)}, "", 10)
	if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Refused) != 0 {
		t.Fatalf("view@1 read %+v %v", page, err)
	}
	if len(page.Rows) != 2 || page.Rows[0].Record.Msg != "asks.popup.resolved" || page.Rows[1].Record.Msg != "asks.popup.shown" {
		t.Fatalf("view@1 rows are not the popup's, newest first: %+v", page.Rows)
	}
	for _, row := range page.Rows {
		if _, leaked := row.Record.Attrs["answer.private"]; leaked {
			t.Errorf("view@1 gave a private value: %+v", row)
		}
	}

	runtimeAdmits, ruleAdmits = ErrRuntimeLogBlocked, true
	if disk, memory := outcomes(); disk == wire.HistoryPageOutcomePage || memory == wire.HistoryPageOutcomePage {
		t.Fatalf("the person's block let an application-log rule read %v and %v", disk, memory)
	}

	// A box or the shared gateway image is refused outright: an
	// application-log rule on the runtime's program does not admit it.
	runtimeAdmits = ErrRuntimeLogRefused
	if disk, memory := outcomes(); disk == wire.HistoryPageOutcomePage || memory == wire.HistoryPageOutcomePage {
		t.Fatalf("a refused reader read through an application-log rule: %v and %v", disk, memory)
	}
}
