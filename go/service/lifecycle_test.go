package service

import (
	"context"
	"fmt"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	"os"
	"runtime"
	"testing"

	"github.com/openabstractions/abstraction-identity/go/testwait"
	"github.com/openabstractions/abstraction-identity/listen"
)

type blockedSink struct{ entered, release chan struct{} }

func (s blockedSink) Write(logstore.Record) error { close(s.entered); <-s.release; return nil }

func TestAdmissionStopsBeforeProviderDrains(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("Program proof unavailable; existing service test verifies refusal")
	}
	sink := blockedSink{make(chan struct{}), make(chan struct{})}
	endpoint := listen.Endpoint(fmt.Sprintf("drain-%d-%d", os.Getpid(), appTestID.Add(1)))
	h, err := Listen(endpoint, sink)
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	h.OnStopped = func() { close(stopped) }
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	callDone := make(chan error, 1)
	go func() { done <- h.Serve(ctx) }()
	go func() { callDone <- wire.NewSinkClient(frameClient(endpoint)).Write(testLogRecord(1, "blocked")) }()
	defer func() {
		cancel()
		h.Close()
		close(sink.release)
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-testwait.After(t):
			t.Error("host failed to drain")
		}
		select {
		case <-callDone:
		case <-testwait.After(t):
			t.Error("client failed to finish")
		}
	}()
	select {
	case <-sink.entered:
	case <-testwait.After(t):
		t.Fatal("write never reached provider")
	}
	h.Close()
	select {
	case <-stopped:
	case <-testwait.After(t):
		t.Fatal("readiness waits for blocked provider")
	}
	select {
	case <-done:
		t.Fatal("Serve returned before provider drained")
	default:
	}
}
