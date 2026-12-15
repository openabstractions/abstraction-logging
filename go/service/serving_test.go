package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// For the runtime's own program, the own-records rule and the emitter match
// admit only the serving process (LOG-P11, LOG-P12; ruling 2026-11-27). A
// peer with the runtime's file identity and another process id fails Serving,
// and so does a reused process id with another creation time. Either peer
// reads the runtime's records as an ordinary program: refused without a rule,
// and without private values under one.
func TestServingRequiresTheServingProcessIDAndCreationTime(t *testing.T) {
	self, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// A reused process id carries another creation time, and on macOS another
	// pidversion (identity ID-M8).
	reused := self
	reused.StartTime = reused.StartTime.Add(time.Millisecond)
	if reused.Generation != 0 {
		reused.Generation++
	}
	for _, test := range []struct {
		name   string
		serves identity.Process
		own    bool
	}{
		{"the serving process", self, true},
		{"another process id", identity.Process{PID: self.PID + 4, StartTime: self.StartTime}, false},
		{"a reused process id", reused, false},
		{"no Serving", identity.Process{}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ruled := false
			policy := appPermit()
			check := policy.Check
			policy.Check = func(ctx context.Context, peer *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
				if !ruled {
					return nil, errors.New("no application-log rule")
				}
				return check(ctx, peer, q)
			}
			policy.ServingProgram = program
			policy.Serving = ServingProcess(test.serves)
			if (policy.Serving == nil) != (test.serves.PID == 0) {
				t.Fatalf("ServingProcess(%+v) returned %v", test.serves, policy.Serving != nil)
			}
			sink, ep, _ := tieredHost(t, policy)
			// The runtime's own record, written over its own connection.
			handler := logging.NewHandler(wire.NewSinkClient(frameClient(ep)), nil)
			slog.New(handler).LogAttrs(context.Background(), slog.LevelWarn, "lease label", slog.String("label.private", "ComfyUI: Wan 2.2"))
			waitRing(t, sink, 1)
			if err := sink.Flush(); err != nil {
				t.Fatal(err)
			}
			reader := wire.NewApplicationHistoryReaderClient(frameClient(ep))
			observer := wire.NewApplicationHistoryObserverClient(frameClient(ep))
			target := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionOneApp, Program: program}
			read := func() map[string][]wire.Record {
				pages := map[string][]wire.Record{}
				memory, err := reader.ReadMemory(target, "", 256, 1<<20, false, 0)
				if err != nil {
					t.Fatal(err)
				}
				disk, err := reader.Read(target, "", 256, 65536)
				if err != nil {
					t.Fatal(err)
				}
				observed, err := observer.Observe(target, "", 256, 65536, 0)
				if err != nil {
					t.Fatal(err)
				}
				for path, outcome := range map[string]wire.HistoryPageOutcome{"ReadMemory": memory.Outcome, "Read": disk.Outcome, "Observe": observed.Outcome} {
					want := wire.HistoryPageOutcomePage
					if !test.own && !ruled {
						want = wire.HistoryPageOutcomeNotPermitted
					}
					if outcome != want {
						t.Errorf("%s: %s, want %s", path, outcome, want)
					}
				}
				pages["ReadMemory"], pages["Read"], pages["Observe"] = memory.Records, disk.Records, observed.Records
				return pages
			}
			read()
			ruled = true
			for path, records := range read() {
				if len(records) != 1 {
					t.Fatalf("%s: %+v", path, records)
				}
				if _, kept := records[0].Attrs["label.private"]; kept != test.own {
					t.Errorf("%s: private value kept %v, want %v", path, kept, test.own)
				}
			}
		})
	}
}

// A view of every program that leaves out the runtime's own rows for lack of
// permission names the runtime, so an empty page is never read as no rows.
func TestViewNamesTheRuntimeItLeavesOut(t *testing.T) {
	self, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	policy := appPermit()
	policy.Check = func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error) {
		return nil, errors.New("no application-log rule")
	}
	policy.ServingProgram = program
	policy.Serving = ServingProcess(identity.Process{PID: self.PID + 4, StartTime: self.StartTime})
	sink, ep, _ := tieredHost(t, policy)
	since := time.Now().Add(-time.Minute)
	slog.New(logging.NewHandler(wire.NewSinkClient(frameClient(ep)), nil)).Warn("runtime row")
	waitRing(t, sink, 1)
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	views := wire.NewViewReaderClient(frameClient(ep))
	page, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since.UTC().Format(time.RFC3339Nano)}, "", 256)
	if err != nil || page.Outcome != wire.ViewOutcomePage {
		t.Fatalf("Read %v %v", page.Outcome, err)
	}
	if len(page.Rows) != 0 || len(page.Refused) != 1 || !identity.SameSubjectProgram(page.Refused[0], program) {
		t.Fatalf("rows %d, refused %v", len(page.Rows), page.Refused)
	}
}

// A reader running the runtime's image, the account's own CLI, reads the
// runtime's rows with no rule. Rows about another caller's request and
// another app's rows stay hidden; a reader of another image gets nothing.
func TestTheRuntimeImageReadsTheRuntimeRows(t *testing.T) {
	self, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	other := identity.NormalizeSubjectProgram(filepath.Join(t.TempDir(), "other-app"))
	if err := os.WriteFile(other, []byte("app"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, same := range []bool{true, false} {
		t.Run(fmt.Sprint(same), func(t *testing.T) {
			policy := appPermit()
			policy.Check = func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error) {
				return nil, errors.New("no application-log rule")
			}
			policy.ServingProgram = program
			policy.Serving = ServingProcess(identity.Process{PID: self.PID + 4, StartTime: self.StartTime})
			policy.SameImage = func(*identity.Peer) bool { return same }
			sink, ep, account := tieredHost(t, policy)
			since := time.Now().Add(-time.Minute)
			runtime, err := logstore.PrepareApplicationResource(program)
			if err != nil {
				t.Fatal(err)
			}
			emitter := logstore.Emitter{Version: 1, Account: account, Program: runtime.Program, Key: runtime.CapturedFileKey}
			if err := sink.WriteAttributed(appRecord("runtime row"), emitter); err != nil {
				t.Fatal(err)
			}
			about := emitter
			about.Subject = other
			if err := sink.WriteAttributed(appRecord("about another app"), about); err != nil {
				t.Fatal(err)
			}
			appWrite(t, sink, account, other, "other app row")
			if err := sink.Flush(); err != nil {
				t.Fatal(err)
			}
			views := wire.NewViewReaderClient(frameClient(ep))
			page, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since.UTC().Format(time.RFC3339Nano)}, "", 256)
			if err != nil || page.Outcome != wire.ViewOutcomePage {
				t.Fatalf("Read %v %v", page.Outcome, err)
			}
			var msgs []string
			for _, row := range page.Rows {
				msgs = append(msgs, row.Record.Msg)
			}
			want := []string{}
			if same {
				want = []string{"runtime row"}
			}
			if !slices.Equal(msgs, want) {
				t.Fatalf("rows %q, want %q (refused %v)", msgs, want, page.Refused)
			}
		})
	}
}
