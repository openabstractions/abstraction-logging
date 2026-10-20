package logging

import (
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	"log/slog"
	"sync"
	"testing"
	"time"
)

// lineSink keeps each record as the line a store would hold: encoded and
// decoded again, so a test sees what crossed the wire format.
type lineSink struct {
	mu      sync.Mutex
	t       *testing.T
	records []wire.Record
}

func newLineSink(t *testing.T) *lineSink { return &lineSink{t: t} }

func (s *lineSink) Write(r wire.Record) error {
	b := wire.Encode(&r)
	decoded, err := wire.Decode(b)
	if err != nil {
		s.t.Errorf("undecodable line %q: %v", b, err)
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, *decoded)
	return nil
}

func (s *lineSink) all() []wire.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]wire.Record(nil), s.records...)
}

// discardSink drops every record.
type discardSink struct{}

func (discardSink) Write(wire.Record) error { return nil }

// The integration an application actually performs: one line, and every
// slog call in the program and its libraries lands in a shared sink.
func TestSlogGoesToTheSinkUnchanged(t *testing.T) {
	sink := newLineSink(t)
	log := slog.New(NewHandler(sink, &Options{Program: "modelget", Job: "job-1"}))

	log.Info("downloading", "url", "https://example.invalid/x.gguf", "bytes", 328597408)
	log.With("phase", "verify").Warn("digest mismatch")

	got := sink.all()
	if len(got) != 2 {
		t.Fatalf("wrote %d records, want 2", len(got))
	}
	if got[0].Msg != "downloading" || got[0].Level != wire.LevelInfo {
		t.Fatalf("first record wrong: %+v", got[0])
	}
	if got[0].Job != "job-1" {
		t.Fatal("the job id was lost; a shared sink without it cannot answer 'what happened to my download'")
	}
	// The count must survive as a count, not as a float.
	if got[0].Attrs["bytes"] != "328597408" {
		t.Fatalf("bytes = %q; JSON numbers are how an int64 quietly becomes a float64", got[0].Attrs["bytes"])
	}
	if got[1].Attrs["phase"] != "verify" || got[1].Level != wire.LevelWarn {
		t.Fatalf("second record wrong: %+v", got[1])
	}
	if len(got[0].Identity) != 1 {
		t.Fatalf("identity = %+v, want the hop-0 claim alone", got[0].Identity)
	}
	claim := got[0].Identity[0]
	if claim.By != "self" || claim.Hop != 0 || claim.Program != "modelget" || claim.UID != -1 || claim.PID == 0 {
		t.Fatalf("hop-0 claim = %+v", claim)
	}
	if claim.Verified {
		t.Fatal("a self-description marked itself verified")
	}
}

// Groups have to flatten, because the reason a shared sink is worth having is
// that `grep job=` works on it.
func TestGroupsFlattenToDottedKeys(t *testing.T) {
	sink := newLineSink(t)
	log := slog.New(NewHandler(sink, &Options{Program: "p"}))
	log.WithGroup("http").With("status", 200).Info("done", slog.Group("peer", "addr", "1.2.3.4"))

	got := sink.all()[0]
	if got.Attrs["http.status"] != "200" {
		t.Fatalf("attrs = %v", got.Attrs)
	}
	if got.Attrs["http.peer.addr"] != "1.2.3.4" {
		t.Fatalf("nested group did not flatten: %v", got.Attrs)
	}
}

// Timestamps must serialise identically in every language. The job layer shipped
// a bug here because Go trimmed trailing zeros and Python did not.
func TestTimestampIsFixedWidth(t *testing.T) {
	ts := wire.FormatTimestamp(time.Date(2026, 9, 2, 18, 4, 5, 220000000, time.UTC))
	if ts != "2026-09-02T18:04:05.220000Z" {
		t.Fatalf("got %s — six digits always, or two implementations disagree about one instant", ts)
	}
}
