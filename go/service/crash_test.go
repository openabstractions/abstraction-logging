package service

import (
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// LOG-S18: the service builds one record at the generated crash level,
// ERROR+4, message crash, for every crash.source; each text keeps its head,
// cut on a character boundary, and a cut text is marked truncated.
func TestObservedCrashRecordForEverySource(t *testing.T) {
	at := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	stack := strings.Repeat("é", crashStackBytes) // two bytes each
	for _, source := range []string{"hook", "supervisor", "dispatcher", "launcher"} {
		t.Run(source, func(t *testing.T) {
			r := ObservedCrash{Kind: "panic", Value: "boom", Stack: stack, Thread: "worker", Source: source,
				Service: "abstraction.logging/crash@1", Method: "Report", ExitCode: 2, HasExit: true, PID: 42, At: at}.Record()
			if r.Level != logstore.Level(wire.CrashLevel) || r.Level.String() != "ERROR+4" || r.Msg != "crash" || r.Schema != logstore.SchemaVersion || !r.Time.Time.Equal(at) {
				t.Fatalf("record %v %q %d %v", r.Level, r.Msg, r.Schema, r.Time)
			}
			got := r.Attrs["crash.stack"]
			if len(got) > crashStackBytes || !utf8.ValidString(got) || !strings.HasPrefix(stack, got) {
				t.Fatalf("stack cut to %d bytes, valid %v", len(got), utf8.ValidString(got))
			}
			want := map[string]string{"crash.kind": "panic", "crash.value": "boom", "crash.thread": "worker", "crash.source": source,
				"crash.service": "abstraction.logging/crash@1", "crash.method": "Report",
				"crash.exit_code": "2", "crash.pid": "42", "crash.stack.truncated": "true"}
			for k, v := range want {
				if r.Attrs[k] != v {
					t.Errorf("%s = %q, want %q", k, r.Attrs[k], v)
				}
			}
			if _, ok := r.Attrs["crash.value.truncated"]; ok {
				t.Error("an uncut value is marked truncated")
			}
		})
	}
	empty := ObservedCrash{}.Record()
	if empty.Attrs["crash.kind"] != "fatal" || empty.Attrs["crash.source"] != "hook" || len(empty.Attrs) != 2 || empty.Time.Time.IsZero() {
		t.Fatalf("defaults %v %v", empty.Attrs, empty.Time)
	}
}
