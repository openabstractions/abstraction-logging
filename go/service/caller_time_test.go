package service

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// The permission check of a log follow takes the caller's time, and the
// follow still answers with the record written while it waits.
func TestLogFollowCheckCarriesTheCallersTime(t *testing.T) {
	f, err := logstore.OpenFileSink(filepath.Join(t.TempDir(), "history"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if runtime.GOOS == "darwin" {
		t.Skip("current Program proof limitation")
	}
	s := &observingSink{FileSink: f, entered: make(chan struct{})}
	endpoint := listen.Endpoint(fmt.Sprintf("lo-%d-%d", os.Getpid(), appTestID.Add(1)))
	h, err := Listen(endpoint, s)
	if err != nil {
		t.Fatal(err)
	}
	var checks, timed atomic.Int32
	if err := h.EnableHistoryPolicy(func(ctx context.Context, _ *identity.Peer) error {
		checks.Add(1)
		if _, ok := ctx.Deadline(); ok {
			timed.Add(1)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- h.Serve(context.Background()) }()
	defer func() {
		h.Close()
		if err := <-served; err != nil {
			t.Error(err)
		}
	}()
	limit, cancel := context.WithCancel(context.Background())
	if deadline, ok := t.Deadline(); ok {
		limit, cancel = context.WithDeadline(context.Background(), deadline)
	}
	defer cancel()
	end := limit.Done()
	observer := wire.NewHistoryObserverClient(waitingFrameClient(endpoint))
	type result struct {
		p wire.Page
		e error
	}
	done := make(chan result, 1)
	go func() {
		p, e := observer.Observe("", 1, 65536, 30000)
		done <- result{p, e}
	}()
	select {
	case <-s.entered:
	case <-end:
		t.Fatal("observer not entered")
	}
	if err := wire.NewSinkClient(frameClient(endpoint)).Write(testLogRecord(1, "followed")); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.e != nil || len(r.p.Records) != 1 || r.p.Records[0].Msg != "followed" {
			t.Fatalf("observe %+v %v", r.p, r.e)
		}
	case <-end:
		t.Fatal("no record")
	}
	if checks.Load() == 0 || timed.Load() != checks.Load() {
		t.Fatalf("%d of %d checks carried the caller's time", timed.Load(), checks.Load())
	}
}
