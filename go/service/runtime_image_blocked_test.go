package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// A reader of the runtime's own image reads the runtime's rows only while
// the runtime's records admit it: a boxed reader and a reader after the
// person's block read none.
func TestTheRuntimeImageReadsTheRuntimeRowsOnlyWhileAdmitted(t *testing.T) {
	self, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for name, runtimeErr := range map[string]error{"blocked": ErrRuntimeLogBlocked, "refused": ErrRuntimeLogRefused, "undecided": ErrHistoryPolicyUnavailable, "admitted": nil} {
		t.Run(name, func(t *testing.T) {
			policy := appPermit()
			policy.Check = func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error) {
				return nil, errors.New("no application-log rule")
			}
			policy.ServingProgram = program
			policy.Serving = ServingProcess(identity.Process{PID: self.PID + 4, StartTime: self.StartTime})
			policy.SameImage = func(*identity.Peer) bool { return true }
			policy.Runtime = func(context.Context, *identity.Peer) error { return runtimeErr }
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
			if err := sink.Flush(); err != nil {
				t.Fatal(err)
			}
			views := wire.NewViewReaderClient(frameClient(ep))
			page, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since.UTC().Format(time.RFC3339Nano)}, "", 256)
			if err != nil || page.Outcome != wire.ViewOutcomePage {
				t.Fatalf("Read %v %v", page.Outcome, err)
			}
			if want := runtimeErr == nil; (len(page.Rows) == 1) != want || len(page.Rows) > 1 {
				t.Fatalf("%d rows, want the runtime row %v", len(page.Rows), want)
			}
		})
	}
}

// A view over many runtime rows, each about another caller's request, opens the reader's file and decides the
// runtime's records once.
func TestTheRuntimeImageIsDecidedOncePerView(t *testing.T) {
	self, err := identity.SelfProcess()
	if err != nil {
		t.Fatal(err)
	}
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var images, decisions atomic.Int32
	policy := appPermit()
	policy.Check = func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error) {
		return nil, errors.New("no application-log rule")
	}
	policy.ServingProgram = program
	policy.Serving = ServingProcess(identity.Process{PID: self.PID + 4, StartTime: self.StartTime})
	policy.SameImage = func(*identity.Peer) bool { images.Add(1); return true }
	policy.Runtime = func(context.Context, *identity.Peer) error { decisions.Add(1); return nil }
	sink, ep, account := tieredHost(t, policy)
	since := time.Now().Add(-time.Minute)
	runtime, err := logstore.PrepareApplicationResource(program)
	if err != nil {
		t.Fatal(err)
	}
	const rows = 5
	for i := 0; i < rows; i++ {
		emitter := logstore.Emitter{Version: 1, Account: account, Program: runtime.Program, Key: runtime.CapturedFileKey, Subject: identity.NormalizeSubjectProgram(filepath.Join(t.TempDir(), fmt.Sprintf("caller-%d.exe", i)))}
		if err := sink.WriteAttributed(appRecord("runtime row"), emitter); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	images.Store(0)
	decisions.Store(0)
	views := wire.NewViewReaderClient(frameClient(ep))
	page, err := views.Read(wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: since.UTC().Format(time.RFC3339Nano)}, "", 256)
	if err != nil || page.Outcome != wire.ViewOutcomePage {
		t.Fatalf("Read %v %v", page.Outcome, err)
	}
	if images.Load() != 1 || decisions.Load() != 1 {
		t.Fatalf("%d image checks and %d runtime decisions for %d rows, want 1 and 1", images.Load(), decisions.Load(), rows)
	}
}
