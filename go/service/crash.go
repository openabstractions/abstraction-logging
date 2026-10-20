package service

import (
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	"strconv"
	"time"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// Crash record bounds. A record keeps the head of each text: the frame that
// crashed comes first in every language's stack.
const (
	crashStackBytes  = 64 << 10
	crashValueBytes  = 16 << 10
	crashOutputBytes = 16 << 10
	crashNameBytes   = 256
)

// ObservedCrash is one crash as this service, a supervisor or a launcher
// observed it (LOG-S18). A crashing process sends only the raw texts
// (logging.thrift Crash); the service builds the record from this.
type ObservedCrash struct {
	// Kind is panic, exception, fatal or exit.
	Kind string
	// Value is the panic value or the exception's type and message.
	Value string
	// Stack is the language's own stack text.
	Stack string
	// Thread names the crashing thread when the language has a name.
	Thread string
	// Source is how the crash reached the service: hook (the crashing
	// process reported it), supervisor (OA's supervisor read the process's
	// crash output after it ended), dispatcher (a generated dispatcher
	// recovered a handler panic) or launcher (the launching provider saw the
	// exit).
	Source string
	// Service and Method name a generated dispatcher's call that panicked.
	Service, Method string
	// ExitCode is the ended process's exit or exception code; HasExit says
	// it was observed.
	ExitCode int64
	HasExit  bool
	// PID is the crashed process; zero when the caller is the process.
	PID int
	// At is when the crash was observed; zero is now.
	At time.Time
	// Output is the last lines a launched program wrote. It is engine output
	// (KIT-P2), kept as crash.output.private for the launching program and
	// the person (LOG-P12).
	Output string
}

// Record is the crash as one record at the generated crash level, ERROR+4,
// message "crash", with the crash attributes of LOG-S18. Every text keeps its
// head, cut on a character boundary; a cut text gains "<key>.truncated" =
// "true". Nothing from the environment or the command line is read.
func (c ObservedCrash) Record() logstore.Record {
	at := c.At
	if at.IsZero() {
		at = time.Now()
	}
	attrs := map[string]string{"crash.kind": c.Kind, "crash.source": c.Source}
	put := func(key, value string, max int) {
		if value == "" {
			return
		}
		if len(value) > max {
			attrs[key+".truncated"] = "true"
			value = cutUTF8(value, max)
		}
		attrs[key] = value
	}
	put("crash.value", c.Value, crashValueBytes)
	put("crash.stack", c.Stack, crashStackBytes)
	put("crash.thread", c.Thread, crashNameBytes)
	put("crash.service", c.Service, crashNameBytes)
	put("crash.method", c.Method, crashNameBytes)
	put("crash.output.private", c.Output, crashOutputBytes)
	if c.HasExit {
		attrs["crash.exit_code"] = strconv.FormatInt(c.ExitCode, 10)
	}
	if c.PID > 0 {
		attrs["crash.pid"] = strconv.Itoa(c.PID)
	}
	if attrs["crash.kind"] == "" {
		attrs["crash.kind"] = "fatal"
	}
	if attrs["crash.source"] == "" {
		attrs["crash.source"] = "hook"
	}
	return logstore.Record{Schema: logstore.SchemaVersion, Time: logstore.Timestamp{Time: at.UTC()},
		Level: logstore.Level(wire.CrashLevel), Msg: "crash", Attrs: attrs}
}

// cutUTF8 keeps at most max bytes of s, cut on a character boundary.
func cutUTF8(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}
