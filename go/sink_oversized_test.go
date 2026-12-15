package logging

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/openabstractions/abstraction-identity/go/testwait"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// refusingSink refuses one message the way the framed transport refuses a
// frame over its limit, before sending (conformance/faults/sink-outage
// oversized-record.json), and records every other write.
type refusingSink struct {
	mu        sync.Mutex
	refuse    string
	delivered []wire.Record
	rebinds   int
}

func (s *refusingSink) Write(r wire.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.Msg == s.refuse {
		return fmt.Errorf("logging: write %q: %w", r.Msg, listen.ErrFrameTooLarge)
	}
	s.delivered = append(s.delivered, r)
	return nil
}

func (s *refusingSink) Rebind(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rebinds++
	return nil
}

// The shared oversized-record fault [LOG-S12; ruling 2026-11-24 generated-only
// 4(b)]: a record the transport refuses before sending is counted failed and
// leaves the queue, and both ordinary records around it arrive, with no
// rebind, no failing state and no transition.
func TestOversizedRecordFixture(t *testing.T) {
	path := privateInput(t, "..", "..", "..", "conformance", "faults", "sink-outage", "oversized-record.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Options struct {
			Capacity         int    `json:"capacity"`
			InitialBackoffMS int    `json:"initial_backoff_ms"`
			MaxBackoffMS     int    `json:"max_backoff_ms"`
			Program          string `json:"program"`
		} `json:"options"`
		Refuse string `json:"refuse"`
		Steps  []struct {
			Log   []string `json:"log"`
			Await string   `json:"await"`
			Close bool     `json:"close"`
		} `json:"steps"`
		Expect struct {
			Counts      outageCounts `json:"counts"`
			Delivered   []string     `json:"delivered"`
			Rebinds     int          `json:"rebinds"`
			Transitions []string     `json:"transitions"`
			Reporter    []string     `json:"reporter"`
		} `json:"expect"`
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	for _, reporter := range []bool{false, true} {
		t.Run(map[bool]string{false: "callbacks", true: "default reporter"}[reporter], func(t *testing.T) {
			inner := &refusingSink{refuse: f.Refuse}
			var mu sync.Mutex
			transitions := []string{}
			opts := AsyncOptions{
				Capacity:       f.Options.Capacity,
				InitialBackoff: time.Duration(f.Options.InitialBackoffMS) * time.Millisecond,
				MaxBackoff:     time.Duration(f.Options.MaxBackoffMS) * time.Millisecond,
				Program:        f.Options.Program,
			}
			var lines *lockedBuffer
			if reporter {
				lines = captureReports(t)
			} else {
				note := func(name string) { mu.Lock(); transitions = append(transitions, name); mu.Unlock() }
				opts.OnFailure = func(error, AsyncCounts) { note("failure") }
				opts.OnOverflow = func(AsyncCounts) { note("overflow") }
				opts.OnRecovery = func(AsyncCounts) { note("recovery") }
			}
			sink := NewAsyncSink(inner, opts)
			logger := slog.New(NewHandler(sink, &Options{Program: f.Options.Program}))
			var final AsyncCounts
			for i, step := range f.Steps {
				switch {
				case step.Log != nil:
					for _, msg := range step.Log {
						logger.Info(msg)
					}
				case step.Await == "settled":
					eventually(t, "settled", func() bool {
						c := sink.Counts()
						return c.Queued == 0 && c.Written+c.Failed+c.Abandoned == c.Accepted
					})
				case step.Close:
					c, err := closeWithin(t, sink, testwait.Remaining(t))
					if err != nil {
						t.Fatal(err)
					}
					final = c
				default:
					t.Fatalf("step %d: unknown step", i)
				}
			}
			if got := countsOf(final); got != f.Expect.Counts {
				t.Fatalf("final counts %+v, want %+v", got, f.Expect.Counts)
			}
			if !strings.Contains(final.LastError, listen.ErrFrameTooLarge.Error()) {
				t.Fatalf("last error %q names no refused frame", final.LastError)
			}
			inner.mu.Lock()
			var messages []string
			for _, r := range inner.delivered {
				messages = append(messages, r.Msg)
			}
			rebinds := inner.rebinds
			inner.mu.Unlock()
			if fmt.Sprint(messages) != fmt.Sprint(f.Expect.Delivered) {
				t.Fatalf("delivered %q, want %q", messages, f.Expect.Delivered)
			}
			if rebinds != f.Expect.Rebinds {
				t.Fatalf("%d rebinds, want %d", rebinds, f.Expect.Rebinds)
			}
			if reporter {
				if got := lines.lines(); fmt.Sprint(got) != fmt.Sprint(f.Expect.Reporter) {
					t.Fatalf("reporter lines %q, want %q", got, f.Expect.Reporter)
				}
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if fmt.Sprint(transitions) != fmt.Sprint(f.Expect.Transitions) {
				t.Fatalf("transitions %v, want %v", transitions, f.Expect.Transitions)
			}
		})
	}
}

// A record the codec refuses is counted failed the same way.
func TestRecordTheCodecRefusesLeavesTheQueue(t *testing.T) {
	inner := &outageSink{}
	refusing := sinkFunc(func(r wire.Record) error {
		if r.Msg == "bad" {
			return &wire.Refusal{Word: "bad_string"}
		}
		return inner.Write(r)
	})
	sink := NewAsyncSink(refusing, AsyncOptions{OnFailure: func(error, AsyncCounts) { t.Error("a refused record reported a failure") }})
	for _, msg := range []string{"one", "bad", "two"} {
		if err := sink.Write(wire.Record{Schema: 1, Msg: msg}); err != nil {
			t.Fatal(err)
		}
	}
	c, err := closeWithin(t, sink, testwait.Remaining(t))
	if err != nil {
		t.Fatal(err)
	}
	delivered, _ := inner.snapshot()
	if c.Written != 2 || c.Failed != 1 || c.Failing || len(delivered) != 2 || delivered[1].Msg != "two" {
		t.Fatalf("counts %+v, delivered %v", c, delivered)
	}
}

// The writer cuts a 20 KiB message to logging.thrift's max_message_bytes on
// a character boundary and marks the record logging.truncated, keeping the
// caller's attributes unchanged [LOG-R8, LOG-K6; rulings 2026-11-24
// generated-only 4(c) and generated-only-2 6(b)].
func TestWriterCutsTheMessageAtMaxMessageBytes(t *testing.T) {
	inner := &outageSink{}
	sink := NewAsyncSink(inner, AsyncOptions{})
	limit := int(wire.MaxMessageBytes)
	// A three-byte character straddles the limit.
	long := strings.Repeat("a", limit-1) + "€" + strings.Repeat("z", 20<<10-limit-2)
	callers := map[string]string{"k": "v"}
	for _, r := range []wire.Record{
		{Schema: 1, Msg: long, Attrs: callers},
		{Schema: 1, Msg: strings.Repeat("b", limit)},
	} {
		if err := sink.Write(r); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := closeWithin(t, sink, testwait.Remaining(t)); err != nil {
		t.Fatal(err)
	}
	delivered, _ := inner.snapshot()
	if len(delivered) != 2 {
		t.Fatalf("delivered %d records", len(delivered))
	}
	cut := delivered[0]
	if cut.Msg != strings.Repeat("a", limit-1) || !utf8.ValidString(cut.Msg) || cut.Attrs["logging.truncated"] != "true" || cut.Attrs["k"] != "v" {
		t.Fatalf("cut record: %d bytes, attrs %v", len(cut.Msg), cut.Attrs)
	}
	if _, changed := callers["logging.truncated"]; changed {
		t.Fatal("the cut changed the caller's attributes")
	}
	if whole := delivered[1]; len(whole.Msg) != limit || whole.Attrs["logging.truncated"] != "" {
		t.Fatalf("a message of exactly the limit: %d bytes, attrs %v", len(whole.Msg), whole.Attrs)
	}
}
