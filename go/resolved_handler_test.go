package logging_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/user"
	"runtime"
	"strings"
	"testing"
	"time"

	facade "github.com/openabstractions/abstraction-facade/go-core/go/abstraction/facade"
	"github.com/openabstractions/abstraction-facade/go-core/resolution"
	"github.com/openabstractions/abstraction-facade/go-core/resolverhost"
	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/go/testwait"
	"github.com/openabstractions/abstraction-identity/listen"
	logging "github.com/openabstractions/abstraction-logging/go"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	"github.com/openabstractions/abstraction-logging/go/service"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

type recordChan chan logstore.Record

func (c recordChan) Write(r logstore.Record) error { c <- r; return nil }

// explicitHandler is the facade handler bound through the resolver at an
// explicit endpoint, trusted by server: NewDefaultHandler over
// resolution.NewVerified, which never selects or starts the installed runtime.
func explicitHandler(program, resolver string, server listen.ServerExpectation) *logging.Handler {
	return logging.NewDefaultHandler(&logging.Options{Program: program, Machine: resolution.NewVerified(resolver, server)})
}

// resolveExplicit is explicitHandler resolved now: the handler, or why it
// cannot deliver.
func resolveExplicit(ctx context.Context, program, resolver string, server listen.ServerExpectation) (*logging.Handler, error) {
	handler := explicitHandler(program, resolver, server)
	if err := handler.Check(ctx); err != nil {
		return nil, err
	}
	return handler, nil
}

func skipWithoutProgramProof(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "darwin" {
		t.Skip("Program-bound local calls remain unproven on Darwin")
	}
}

func startLogService(t *testing.T, name string) (string, recordChan) {
	t.Helper()
	endpoint := listen.Endpoint(fmt.Sprintf("%s-%d", name, os.Getpid()))
	records := make(recordChan, 8)
	host, err := service.Listen(endpoint, records)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- host.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		host.Close()
		<-done
	})
	return endpoint, records
}

func startResolver(t *testing.T, name, logEndpoint string, ready bool) string {
	t.Helper()
	endpoint := listen.Endpoint(fmt.Sprintf("%s-%d", name, os.Getpid()))
	catalog, err := resolverhost.New([]resolverhost.Candidate{{Ready: ready, Reference: facade.ServiceReference{
		Provider: "logging-test", Capability: "abstraction.logging", Contract: "abstraction.logging/sink@1",
		Scope: facade.ScopeLocal, Transport: resolution.LocalTransport, Endpoint: logEndpoint, Guarantees: []string{},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	host, err := resolverhost.Listen(endpoint, catalog, func(*identity.Peer, facade.ServiceReference) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- host.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		host.Close()
		<-done
	})
	return endpoint
}

func thisProgram(t *testing.T) listen.ServerExpectation {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		current, err := user.Current()
		if err != nil {
			t.Fatal(err)
		}
		return listen.ServerExpectation{Principal: identity.User{Kind: "windows", SID: current.Uid}, Program: exe}
	}
	return listen.ServerExpectation{Principal: identity.User{Kind: "posix", UID: os.Geteuid(), GID: -1}, Program: exe}
}

func receive(t *testing.T, records recordChan) logstore.Record {
	t.Helper()
	select {
	case r := <-records:
		return r
	case <-testwait.After(t):
		t.Fatal("no record reached the service")
		return logstore.Record{}
	}
}

func assertThroughService(t *testing.T, r logstore.Record, program, msg string) {
	t.Helper()
	if r.Msg != msg || r.Attrs["k"] != "v" || len(r.Identity) != 2 {
		t.Fatalf("record %+v", r)
	}
	if w := r.Identity[0]; w.By != logstore.BySelf || w.Verified || w.Hop != 0 || w.Program != program {
		t.Fatalf("writer claim %+v", w)
	}
	if s := r.Identity[1]; !s.Verified || s.Hop != 1 || !strings.HasPrefix(s.By, "identity/") || s.Exe == "" {
		t.Fatalf("service stamp %+v", s)
	}
}

func TestExplicitHandlerResolvesEagerly(t *testing.T) {
	skipWithoutProgramProof(t)
	logEndpoint, records := startLogService(t, "lrv")
	resolver := startResolver(t, "lrr", logEndpoint, true)
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	handler, err := resolveExplicit(ctx, "eager", resolver, thisProgram(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := handler.Check(ctx); err != nil {
		t.Fatalf("check after resolve: %v", err)
	}
	slog.New(handler).Warn("resolved eagerly", "k", "v")
	r := receive(t, records)
	assertThroughService(t, r, "eager", "resolved eagerly")
	if r.Level != logstore.LevelWarn {
		t.Fatalf("level %v", r.Level)
	}
}

func TestExplicitHandlerReportsTypedRefusal(t *testing.T) {
	skipWithoutProgramProof(t)
	logEndpoint, _ := startLogService(t, "lnr")
	resolver := startResolver(t, "lnrr", logEndpoint, false)
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	handler, err := resolveExplicit(ctx, "refused", resolver, thisProgram(t))
	var refusal *resolution.Error
	if handler != nil || !errors.As(err, &refusal) || string(refusal.Status) != facade.ResolutionStatusNotReady.String() {
		t.Fatalf("handler %v, error %v", handler, err)
	}
	lazy := explicitHandler("refused", resolver, thisProgram(t))
	if err := lazy.Check(ctx); !errors.As(err, &refusal) || string(refusal.Status) != facade.ResolutionStatusNotReady.String() {
		t.Fatalf("check on a lazy handler: %v", err)
	}
}

// VISION.md 2026-09-16: an adopted capability with no runtime fails with the
// facade's resolution error, visibly [LOG-S11]. Over the real transport, a
// resolver endpoint nobody listens on gives no handler and runtime_unavailable.
func TestExplicitHandlerWithNoRuntimeIsTheResolutionError(t *testing.T) {
	nobody := listen.Endpoint(fmt.Sprintf("lnobody-%d", os.Getpid()))
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	handler, err := resolveExplicit(ctx, "absent", nobody, thisProgram(t))
	var refused *resolution.Error
	if handler != nil || !errors.As(err, &refused) {
		t.Fatalf("handler %v, error %T %v; want no handler and *ResolutionError", handler, err, err)
	}
	if refused.Status != resolution.RuntimeUnavailable || refused.Contract != "abstraction.logging/sink@1" ||
		refused.LookedFor != "the explicit endpoint "+nobody || !strings.Contains(err.Error(), " at the explicit endpoint "+nobody) {
		t.Fatalf("resolution error %+v: %v", refused, err)
	}
	// The lazy handler queues the record and returns; Close reports the error.
	lazy := explicitHandler("absent", nobody, thisProgram(t))
	if err := lazy.Handle(ctx, slog.NewRecord(time.Now(), slog.LevelInfo, "lost", 0)); err != nil {
		t.Fatalf("Handle refused the record: %v", err)
	}
	counts, err := lazy.Close(ctx)
	if !errors.As(err, &refused) || refused.Status != resolution.RuntimeUnavailable || refused.LookedFor != "the explicit endpoint "+nobody ||
		!strings.Contains(err.Error(), " at the explicit endpoint "+nobody) || counts.Failed != 1 {
		t.Fatalf("a record through the lazy handler with no runtime: %+v, %v", counts, err)
	}
}

func TestExplicitHandlerRefusesAnotherServer(t *testing.T) {
	skipWithoutProgramProof(t)
	logEndpoint, _ := startLogService(t, "lws")
	resolver := startResolver(t, "lwsr", logEndpoint, true)
	wrong := thisProgram(t)
	wrong.Program = wrong.Program + ".not-this-program"
	ctx, cancel := testwait.ContextFrom(t, context.Background())
	defer cancel()
	if handler, err := resolveExplicit(ctx, "wrong", resolver, wrong); handler != nil || err == nil {
		t.Fatalf("resolved against an untrusted server: %v %v", handler, err)
	}
}

// The README quickstart: main returns right after its last slog call, and the
// deferred Close has delivered every record, the last one included, before
// the deferred call returns.
func TestQuickstartDeferredCloseDeliversTheLastRecord(t *testing.T) {
	skipWithoutProgramProof(t)
	logEndpoint, records := startLogService(t, "lqs")
	resolver := startResolver(t, "lqsr", logEndpoint, true)
	main := func() {
		h := explicitHandler("my-app", resolver, thisProgram(t))
		defer h.Close(context.Background())
		slog.New(h).Info("worker started", "component", "indexer")
		slog.New(h).Error("last words before exit")
	}
	main()
	var got []string
	for len(got) < 3 {
		select {
		case r := <-records:
			got = append(got, r.Msg)
			continue
		default:
		}
		break
	}
	if len(got) != 2 || got[0] != "worker started" || got[1] != "last words before exit" {
		t.Fatalf("delivered before main returned: %q", got)
	}
}

// Close without a deadline is bounded by DefaultCloseTimeout, so a deferred
// Close at exit returns while the service is unreachable.
func TestCloseWithoutDeadlineIsBounded(t *testing.T) {
	unreachable := errors.New("service unreachable")
	queue := logging.NewAsyncSink(sinkFunc(func(wire.Record) error { return unreachable }),
		logging.AsyncOptions{OnFailure: func(error, logging.AsyncCounts) {}})
	h := logging.NewHandler(queue, &logging.Options{Program: "bounded-close"})
	slog.New(h).Info("never delivered")
	began := time.Now()
	counts, err := h.Close(context.Background())
	took := time.Since(began)
	if !errors.Is(err, logging.ErrCloseDeadline) || counts.Failed != 1 {
		t.Fatalf("Close: %+v, %v", counts, err)
	}
	if took < logging.DefaultCloseTimeout-time.Second || took > logging.DefaultCloseTimeout+2*time.Second {
		t.Fatalf("Close without a deadline took %v, want about %v", took, logging.DefaultCloseTimeout)
	}
}

type sinkFunc func(wire.Record) error

func (f sinkFunc) Write(r wire.Record) error { return f(r) }
