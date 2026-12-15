package service

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"sync"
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
	ruleAdmits := false
	var runtimeMu sync.Mutex
	runtimeAdmits := error(errNotPerson)
	setRuntime := func(err error) { runtimeMu.Lock(); runtimeAdmits = err; runtimeMu.Unlock() }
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
	policy.Runtime = func(context.Context, *identity.Peer) error {
		runtimeMu.Lock()
		defer runtimeMu.Unlock()
		return runtimeAdmits
	}
	person := false
	policy.Person = func(context.Context, *identity.Peer) error {
		if !person {
			return errNotPerson
		}
		return nil
	}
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
	otherProgram := filepath.Join(t.TempDir(), "other.exe")
	otherTarget, err := logstore.PrepareApplicationResource(otherProgram)
	if err != nil {
		t.Fatal(err)
	}
	other := logstore.Emitter{Version: 1, Account: account, Program: otherTarget.Program, Key: otherTarget.CapturedFileKey}
	if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(now.Add(-4 * time.Second)), Level: logstore.LevelInfo, Msg: "other.note"}, other); err != nil {
		t.Fatal(err)
	}
	waitRing(t, sink, 4)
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
				if _, leaked := r.Attrs["answer.private"]; leaked && !person {
					t.Errorf("a private value reached a reader other than the person's own viewer: %+v", r)
				}
			}
		}
		return disk.Outcome, memory.Outcome
	}
	if disk, memory := outcomes(); disk != wire.HistoryPageOutcomeNotPermitted || memory != wire.HistoryPageOutcomeNotPermitted {
		t.Fatalf("an unadmitted caller read %v and %v", disk, memory)
	}

	setRuntime(nil)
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

	setRuntime(ErrRuntimeLogBlocked)
	ruleAdmits = true
	if disk, memory := outcomes(); disk == wire.HistoryPageOutcomePage || memory == wire.HistoryPageOutcomePage {
		t.Fatalf("the person's block let an application-log rule read %v and %v", disk, memory)
	}

	// A box or the shared gateway image is refused outright: an
	// application-log rule on the runtime's program does not admit it.
	setRuntime(ErrRuntimeLogRefused)
	if disk, memory := outcomes(); disk == wire.HistoryPageOutcomePage || memory == wire.HistoryPageOutcomePage {
		t.Fatalf("a refused reader read through an application-log rule: %v and %v", disk, memory)
	}

	// The person's own viewer reads the runtime's records only when the
	// runtime-log decision is made: one that cannot be made refuses.
	person, ruleAdmits = true, false
	t.Run("person undecided", func(t *testing.T) {
		setRuntime(ErrHistoryPolicyUnavailable)
		if disk, memory := outcomes(); disk == wire.HistoryPageOutcomePage || memory == wire.HistoryPageOutcomePage {
			t.Fatalf("an undecided runtime-log decision let the person's viewer read %v and %v", disk, memory)
		}
		all := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionAllApps}
		memory, err := reader.ReadMemory(all, "", 256, 1<<20, false, 0)
		if err != nil || memory.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("an all-apps memory read: %+v %v", memory, err)
		}
		if got := messages(memory.Records); len(got) != 1 || got[0] != "other.note" {
			t.Fatalf("an all-apps memory read served %v, want the other app's record alone", got)
		}
		page, err := view.Read(wire.ViewSelection{Programs: []string{runtimeProgram, otherProgram}, IncludeOA: true,
			Since: now.Add(-time.Hour).UTC().Format(time.RFC3339Nano)}, "", 10)
		if err != nil || page.Outcome != wire.ViewOutcomePage {
			t.Fatalf("view@1 read %+v %v", page, err)
		}
		for _, row := range page.Rows {
			if row.Record.Msg != "other.note" {
				t.Fatalf("view@1 served the runtime's record %q", row.Record.Msg)
			}
		}
		for _, msg := range packageMessages(t, ep, wire.PackageRequest{AllPrograms: true, Programs: []string{}, Sources: []string{},
			Since: wire.FormatTimestamp(now.Add(-time.Hour)), Until: wire.FormatTimestamp(time.Now())}) {
			if msg != "other.note" {
				t.Fatalf("a package served the runtime's record %q", msg)
			}
		}
	})

	// A follow that began while the decision admitted rechecks it at its
	// wake: an undecided decision ends it.
	t.Run("person follow undecided", func(t *testing.T) {
		setRuntime(nil)
		start, err := reader.ReadMemory(target, logstore.EndCursor, 256, 1<<20, false, 0)
		if err != nil || start.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("the follow's start: %+v %v", start, err)
		}
		followed := make(chan wire.ApplicationMemoryPage, 1)
		go func() {
			page, err := reader.ReadMemory(target, start.Next, 256, 1<<20, false, 30000)
			if err != nil {
				t.Error(err)
			}
			followed <- page
		}()
		setRuntime(ErrHistoryPolicyUnavailable)
		if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelInfo, Msg: "asks.popup.shown"}, emitter); err != nil {
			t.Fatal(err)
		}
		if page := <-followed; page.Outcome == wire.HistoryPageOutcomePage && len(page.Records) > 0 {
			t.Fatalf("an undecided runtime-log decision let a follow read %+v", page.Records)
		}
	})
}

func messages(records []wire.Record) []string {
	out := []string{}
	for _, r := range records {
		out = append(out, r.Msg)
	}
	return out
}

// packageMessages prepares a package through package@1 and returns the
// messages of its records.
func packageMessages(t *testing.T, ep string, request wire.PackageRequest) []string {
	t.Helper()
	packages := wire.NewPackagerClient(frameClient(ep))
	prepared, err := packages.Prepare(request)
	if err != nil || prepared.Outcome != wire.PackageOutcomeAccepted {
		t.Fatalf("Prepare: %+v %v", prepared, err)
	}
	var data []byte
	for {
		chunk, err := packages.Read(prepared.ID, int64(len(data)), 3000)
		if err != nil {
			t.Fatal(err)
		}
		if chunk.Outcome == wire.PackageReadOutcomePreparing {
			continue
		}
		if chunk.Outcome != wire.PackageReadOutcomeData {
			t.Fatalf("Read: %+v", chunk.Outcome)
		}
		data = append(data, chunk.Data...)
		if chunk.EOF {
			break
		}
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	member, err := archive.Open("records.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer member.Close()
	lines, err := io.ReadAll(member)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range bytes.Split(bytes.TrimSpace(lines), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		row, err := wire.DecodeViewRow(line)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, row.Record.Msg)
	}
	return out
}
