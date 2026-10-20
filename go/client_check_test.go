//go:build windows || linux

package logging

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/openabstractions/abstraction-facade/go-core/resolution"
	"github.com/openabstractions/abstraction-facade/go/client"
	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
)

// absentEndpointSeq names each Windows fixture pipe with the process id and a
// counter; the wall clock repeats within one timer tick.
var absentEndpointSeq atomic.Int64

func absentEndpoint(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		return fmt.Sprintf(`\\.\pipe\oa-logging-check-%d-%d`, os.Getpid(), absentEndpointSeq.Add(1))
	}
	return filepath.Join(t.TempDir(), "runtime.sock")
}

// selfServer is a server expectation naming this test binary and account.
func selfServer(t *testing.T) listen.ServerExpectation {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	principal, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	server := listen.ServerExpectation{Principal: identity.User{Kind: "windows", SID: principal.Uid}, Program: exe}
	if runtime.GOOS == "linux" {
		server.Principal = identity.User{Kind: "posix", UID: os.Geteuid(), GID: -1}
	}
	return server
}

func TestCheckReportsTheResolutionError(t *testing.T) {
	endpoint := absentEndpoint(t)
	handler := NewDefaultHandler(&Options{Program: "check-test", Machine: client.NewVerified(endpoint, selfServer(t))})
	err := handler.Check(context.Background())
	var refused *resolution.Error
	if !errors.As(err, &refused) || refused.Status != resolution.RuntimeUnavailable || refused.LookedFor != "the explicit endpoint "+endpoint {
		t.Fatalf("check: %v", err)
	}
}

func TestCheckHasNothingToResolveForOtherSinks(t *testing.T) {
	for _, h := range []*Handler{NewHandler(newLineSink(t), nil), NewHandler(discardSink{}, nil)} {
		if err := h.Check(context.Background()); err != nil {
			t.Fatalf("check on %T: %v", h.sink, err)
		}
	}
}

func TestResolveReportsWithoutAnInstalledRuntime(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if h, err := Resolve(ctx, "resolve-test"); err == nil || h != nil {
		t.Fatalf("resolve with a cancelled context: %v %v", h, err)
	}
}
