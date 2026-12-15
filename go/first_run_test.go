package logging_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go-core/go/abstraction/facade"
	"github.com/openabstractions/abstraction-facade/go-core/resolution"
	"github.com/openabstractions/abstraction-facade/go-core/resolverhost"
	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
)

// proofDelay stands for a runtime proving a program it has not seen before on
// a busy machine: the resolver answers this long after the connection opens.
const proofDelay = 5 * time.Second

// startSlowResolver is startResolver whose every connection waits proofDelay
// before it is answered.
func startSlowResolver(t *testing.T, name, logEndpoint string) string {
	t.Helper()
	endpoint := listen.Endpoint(fmt.Sprintf("%s-%d", name, os.Getpid()))
	catalog, err := resolverhost.New([]resolverhost.Candidate{{Ready: true, Reference: facade.ServiceReference{
		Provider: "logging-test", Capability: "abstraction.logging", Contract: "abstraction.logging/sink@1",
		Scope: facade.ScopeLocal, Transport: resolution.LocalTransport, Endpoint: logEndpoint, Guarantees: []string{},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	l, err := listen.Listen(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				select {
				case <-time.After(proofDelay):
				case <-ctx.Done():
					return
				}
				//unchecked: a test resolver; the client reports what it received
				_ = resolverhost.HandleConnection(ctx, conn, catalog, func(*identity.Peer, facade.ServiceReference) bool { return true })
			}()
		}
	}()
	t.Cleanup(func() {
		cancel()
		l.Close()
		<-done
	})
	return endpoint
}

// A program the runtime has not seen before logs one record and ends, on a
// runtime whose first proof of it takes five seconds. The record arrives: the
// resolution takes no time of its own, and closing without the app's deadline
// waits for the first binding as long as the runtime answers.
func TestAFirstRunRecordArrivesWhileTheRuntimeProvesTheProgram(t *testing.T) {
	skipWithoutProgramProof(t)
	logEndpoint, records := startLogService(t, "lfr")
	resolver := startSlowResolver(t, "lfrr", logEndpoint)
	h := explicitHandler("first-run", resolver, thisProgram(t))
	began := time.Now()
	slog.New(h).Info("first record", "k", "v")
	if took := time.Since(began); took > time.Second {
		t.Fatalf("logging one record took %v; a log statement never waits on resolution", took)
	}
	counts, err := h.Close(context.Background())
	if err != nil || counts.Written != 1 || counts.Failed != 0 {
		t.Fatalf("Close: %+v, %v", counts, err)
	}
	if took := time.Since(began); took < proofDelay {
		t.Fatalf("closed after %v, before the runtime answered", took)
	}
	assertThroughService(t, receive(t, records), "first-run", "first record")
}
