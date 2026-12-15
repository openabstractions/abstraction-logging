package logging_test

// The adopted handler binds through any resolution.ServiceResolver. These
// tests use a resolver that stands for an installed runtime that cannot start.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-facade/go-core/bootstrap"
	"github.com/openabstractions/abstraction-facade/go-core/resolution"
	logging "github.com/openabstractions/abstraction-logging/go"
)

const (
	// startTakes outlasts a delivery's five-second write timeout by one
	// second, so a delivery never waits for the start.
	startTakes = 6 * time.Second
	// statementLimit bounds 200 log statements; queuing one takes
	// microseconds, so a second is a thousandfold margin.
	statementLimit = time.Second
	// startBegins bounds the delivery goroutine's first resolution, which
	// begins at once; five seconds covers a loaded test machine.
	startBegins = 5 * time.Second
	// retryWindow is startTakes plus one second for the delivery's retries.
	retryWindow = startTakes + time.Second
	// closeLimit bounds Close, which reports the remembered failure at once.
	closeLimit = 2 * time.Second
)

// failedStart is a resolver whose one start takes longer than a delivery's
// write timeout and then fails; every later resolution reports the
// remembered failure at once.
type failedStart struct {
	starts  atomic.Int32
	started chan struct{}
	once    sync.Once
	mu      sync.Mutex
	failed  error
}

func (r *failedStart) ResolveService(ctx context.Context, contract string, _ resolution.Requirements) (resolution.Binding, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failed == nil {
		r.starts.Add(1)
		r.once.Do(func() { close(r.started) })
		select {
		case <-time.After(startTakes):
		case <-ctx.Done():
		}
		r.failed = fmt.Errorf("%w: the runtime exited at start", bootstrap.ErrActivationRefused)
	}
	return resolution.Binding{}, &resolution.Error{Status: resolution.RuntimeUnavailable, Capability: "abstraction.logging", Contract: contract, LookedFor: "the installed runtime", Err: r.failed}
}

// While the installed runtime cannot start, a log statement never waits on it.
// The record is queued at once, the start runs once and is remembered when it
// fails, and Close reports the failure with every queued record counted.
func TestAdoptedHandlerNeverBlocksWhileTheRuntimeCannotStart(t *testing.T) {
	resolver := &failedStart{started: make(chan struct{})}
	var failures atomic.Int32
	h := logging.NewDefaultHandler(&logging.Options{Program: "blocked-start", Machine: resolver, OnFailure: func(error, logging.AsyncCounts) { failures.Add(1) }})
	logger := slog.New(h)
	began := time.Now()
	for i := range 200 {
		logger.Info("record while the runtime cannot start", "i", i)
	}
	if took := time.Since(began); took > statementLimit {
		t.Fatalf("200 log statements took %v while the runtime could not start", took)
	}
	select {
	case <-resolver.started:
	case <-time.After(startBegins):
		t.Fatal("the start never began")
	}
	// The delivery goroutine retries with backoff while the one start runs.
	time.Sleep(retryWindow)
	if n := resolver.starts.Load(); n != 1 {
		t.Fatalf("%d starts, want one start and its failure remembered", n)
	}
	counts := h.Counts()
	if counts.Accepted != 200 || counts.Queued != 200 || !counts.Failing || failures.Load() != 1 {
		t.Fatalf("counts %+v failures %d, want 200 queued and one failure transition", counts, failures.Load())
	}
	ctx, cancel := context.WithTimeout(context.Background(), closeLimit)
	defer cancel()
	began = time.Now()
	counts, err := h.Close(ctx)
	var refused *resolution.Error
	if !errors.As(err, &refused) || refused.Status != resolution.RuntimeUnavailable || !errors.Is(err, bootstrap.ErrActivationRefused) {
		t.Fatalf("Close: %v", err)
	}
	if counts.Failed != 200 || counts.Abandoned != 0 || counts.Written != 0 || time.Since(began) > closeLimit {
		t.Fatalf("Close counts %+v after %v", counts, time.Since(began))
	}
	if n := resolver.starts.Load(); n != 1 {
		t.Fatalf("Close started the runtime again within the retry wait: %d starts", n)
	}
}

// refusingResolver fails the test when it is asked to resolve.
type refusingResolver struct{ t *testing.T }

func (r refusingResolver) ResolveService(context.Context, string, resolution.Requirements) (resolution.Binding, error) {
	r.t.Error("resolution after cancellation")
	return resolution.Binding{}, errors.New("not resolved")
}

func TestAdoptedHandlerCanceledBeforeSelection(t *testing.T) {
	handler := logging.NewDefaultHandler(&logging.Options{Program: "trust-test", Machine: refusingResolver{t}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := handler.Handle(ctx, slog.NewRecord(time.Now(), slog.LevelInfo, "canceled", 0)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
