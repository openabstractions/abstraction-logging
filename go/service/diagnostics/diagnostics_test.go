package diagnostics

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/go/testwait"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// recordingSink keeps the messages the adopted handler delivers.
type recordingSink struct {
	mu   sync.Mutex
	msgs []string
}

func (s *recordingSink) Write(r wire.Record) error {
	s.mu.Lock()
	s.msgs = append(s.msgs, r.Msg)
	s.mu.Unlock()
	return nil
}

func (s *recordingSink) messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.msgs...)
}

// stalledSink holds its first delivery until release closes.
type stalledSink struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *stalledSink) Write(wire.Record) error {
	s.once.Do(func() { close(s.started) })
	<-s.release
	return nil
}

func TestResolveDiagnosticsRetainsExplicitStderrOnResolutionFailure(t *testing.T) {
	var stderr, expected bytes.Buffer
	var resolutionContext context.Context
	handler, closeDiagnostics := ResolveDiagnostics("provider", &stderr, func(ctx context.Context, program string) (*logging.Handler, error) {
		resolutionContext = ctx
		deadline, ok := ctx.Deadline()
		if program != "provider" || !ok || time.Until(deadline) <= 0 || time.Until(deadline) > 2*time.Second {
			t.Fatal("resolution program or budget changed", program, deadline)
		}
		return nil, errors.New("runtime unavailable")
	})
	if !errors.Is(resolutionContext.Err(), context.Canceled) {
		t.Fatal("resolution context was not released")
	}
	record := slog.NewRecord(time.Unix(42, 0).UTC(), slog.LevelInfo, "explicit diagnostics", 0)
	record.AddAttrs(slog.String("key", "value"))
	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if err := slog.NewTextHandler(&expected, nil).Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	closeDiagnostics()
	closeDiagnostics()
	if stderr.String() != expected.String() {
		t.Fatalf("diagnostic bytes changed: %q, want %q", stderr.String(), expected.String())
	}
}

func TestResolveDiagnosticsKeepsPrivateValuesOffStderr(t *testing.T) {
	var stderr bytes.Buffer
	handler, closeDiagnostics := ResolveDiagnostics("provider", &stderr, func(context.Context, string) (*logging.Handler, error) {
		return nil, errors.New("runtime unavailable")
	})
	defer closeDiagnostics()
	slog.New(handler).Info("event", "path.private", "C:/secret", "kept", "yes")
	if out := stderr.String(); strings.Contains(out, "secret") || !strings.Contains(out, "kept=yes") {
		t.Fatalf("standard error line = %q", out)
	}
}

func TestResolveDiagnosticsOwnsAdoptedHandlerThroughClose(t *testing.T) {
	var stderr bytes.Buffer
	sink := &recordingSink{}
	adopted := logging.NewHandler(logging.NewAsyncSink(sink, logging.AsyncOptions{}), nil)
	handler, closeDiagnostics := ResolveDiagnostics("provider", &stderr, func(context.Context, string) (*logging.Handler, error) { return adopted, nil })
	if handler != adopted {
		t.Fatal("resolved handler identity changed")
	}
	slog.New(handler).Info("retained record")
	closeDiagnostics()
	closeDiagnostics()
	if got := sink.messages(); len(got) != 1 || got[0] != "retained record" || stderr.Len() != 0 {
		t.Fatal(got, stderr.String())
	}
	if err := handler.Handle(context.Background(), slog.NewRecord(time.Now(), slog.LevelInfo, "after close", 0)); !errors.Is(err, logging.ErrSinkClosed) {
		t.Fatal("adopted handler was not closed", err)
	}
}

func TestResolveDiagnosticsReportsShutdownFailureOnce(t *testing.T) {
	var stderr bytes.Buffer
	sink := &stalledSink{started: make(chan struct{}), release: make(chan struct{})}
	queue := logging.NewAsyncSink(sink, logging.AsyncOptions{})
	defer func() {
		close(sink.release)
		ctx, cancel := testwait.ContextFrom(t, context.Background())
		defer cancel()
		if _, err := queue.Close(ctx); err != nil {
			t.Fatal("fixture worker did not join", err)
		}
	}()
	handler, closeDiagnostics := ResolveDiagnostics("provider", &stderr, func(context.Context, string) (*logging.Handler, error) {
		return logging.NewHandler(queue, nil), nil
	})
	slog.New(handler).Info("pending record")
	<-sink.started
	closeDiagnostics()
	first := stderr.String()
	closeDiagnostics()
	if stderr.String() != first || !strings.HasPrefix(first, "logging shutdown: ") || strings.Count(first, "\n") != 1 || !strings.Contains(first, logging.ErrCloseDeadline.Error()) {
		t.Fatalf("shutdown diagnostic changed or repeated: %q", stderr.String())
	}
}
