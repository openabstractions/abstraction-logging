package service

import (
	"context"
	"errors"
	"github.com/openabstractions/abstraction-identity/go/testwait"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestObservationDisconnectReleasesSlot(t *testing.T) {
	f, e := logstore.OpenFileSink(filepath.Join(t.TempDir(), "history"))
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	s := &observingSink{FileSink: f, entered: make(chan struct{})}
	h, endpoint, _ := observationHost(t, s, false)
	c := wire.NewHistoryObserverClient(waitingFrameClient(endpoint))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, e := c.WithContext(ctx).Observe("", 1, 65536, 30000); done <- e }()
	select {
	case <-s.entered:
	case <-testwait.After(t):
		t.Fatal("provider wait not entered")
	}
	for held := time.Now().Add(3 * time.Second); s.HistoryGate().Waiting() != 1 && time.Now().Before(held); {
		runtime.Gosched()
	}
	if s.HistoryGate().Waiting() != 1 {
		t.Fatal("missing observation slot")
	}
	cancel()
	select {
	case e = <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-testwait.After(t):
		t.Fatal("caller did not cancel")
	}
	deadline := testwait.Deadline(t)
	for s.HistoryGate().Waiting() != 0 || len(h.calls) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("disconnected caller retained observer=%d calls=%d", s.HistoryGate().Waiting(), len(h.calls))
		}
		runtime.Gosched()
	}
	// Cancellation concerns observation only: writing and a fresh observation remain usable.
	if e = wire.NewSinkClient(frameClient(endpoint)).Write(testLogRecord(1, "after canceled wait")); e != nil {
		t.Fatal(e)
	}
	p, e := c.Observe("", 1, 65536, 1000)
	if e != nil || len(p.Records) != 1 || p.Records[0].Msg != "after canceled wait" {
		t.Fatalf("fresh call %+v %v", p, e)
	}
}
