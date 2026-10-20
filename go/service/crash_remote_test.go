package service

import (
	"encoding/json"
	"testing"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// Ruling 2026-11-23 section 5: crash@1 Report is local only. A Report that
// arrives through a remote reference is refused at resolution, before
// admission and before the service's crash receiver runs.
func TestCrashReportRefusedFromRemoteReference(t *testing.T) {
	frame := []byte(`{"version":1,"service":"abstraction.logging/crash@1","method":"Report","arguments":{"crash":{"kind":"panic","value":"boom","stack":"main.main()","thread":"1","program":"app:remote"}}}`)
	handler := crashReceiver{&receiver{}}
	if profile := wire.RemoteMethodProfile(&wire.CrashReporterDispatcher{Handler: handler}, "abstraction.logging/crash@1", "Report"); profile == "see" || profile == "call" || profile == "delegate" || profile == "person" {
		t.Fatalf("crash@1 Report is remotely callable with profile %q", profile)
	}
	admitted := false
	admit := func(contract, method, profile string) error { admitted = true; return nil }
	reply, err := wire.ServeEndpointRemote(frame, "openabstractions", "", admit, &wire.CrashReporterDispatcher{Handler: handler})
	var envelope struct {
		Ok      bool
		Payload struct{ Code, Message string }
	}
	if err != nil || json.Unmarshal(reply, &envelope) != nil || envelope.Ok || envelope.Payload.Code != "unsupported" || envelope.Payload.Message != "remote:local_only" {
		t.Fatalf("remote Report = %q, %v; want unsupported remote:local_only", reply, err)
	}
	if admitted {
		t.Fatal("remote Report reached admission")
	}
}
