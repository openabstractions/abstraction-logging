package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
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
