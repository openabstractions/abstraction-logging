package store

import (
	"context"

	"path/filepath"
	"strings"
	"testing"
	"time"

	watch "github.com/openabstractions/abstraction-watch/go"
)

func ringMessages(page MemoryPage) string {
	var out []string
	for _, r := range page.Records {
		out = append(out, r.Record.Msg)
	}
	return strings.Join(out, ",")
}

// ReadMemory returns the rings of every application in admission order,
// filters by emitter and by what stayed in memory, pages by count and
// continues after its cursor; a trusted record written directly is in its
// emitter's ring as persisted.
func TestReadMemoryPagesRingsInAdmissionOrder(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	a, b := tierEmitter(t, "a"), tierEmitter(t, "b")
	for i, step := range []struct {
		em  Emitter
		lvl Level
		msg string
	}{{a, LevelInfo, "a1"}, {b, LevelInfo, "b1"}, {a, LevelWarn, "a2"}, {b, LevelDebug, "b2"}, {a, LevelInfo, "a3"}} {
		if err := s.AdmitAttributed(tierRecord(step.lvl, step.msg), step.em); err != nil {
			t.Fatal(i, err)
		}
	}
	if err := s.WriteAttributed(tierRecord(LevelInfo, "b-trusted"), b); err != nil {
		t.Fatal(err)
	}
	all := s.ReadMemory(MemoryQuery{Limit: 256})
	if got := ringMessages(all); got != "a1,b1,a2,b2,a3,b-trusted" || !all.AtEnd || len(all.MissedFrom) != 0 {
		t.Fatalf("all rings: %q %+v", got, all)
	}
	onlyA := func(em Emitter) bool { return em.Program == a.Program }
	if got := ringMessages(s.ReadMemory(MemoryQuery{Select: onlyA, Limit: 256})); got != "a1,a2,a3" {
		t.Fatalf("one application: %q", got)
	}
	if got := ringMessages(s.ReadMemory(MemoryQuery{MemoryOnly: true, Limit: 256})); got != "a1,b1,b2,a3" {
		t.Fatalf("memory only: %q", got)
	}
	first := s.ReadMemory(MemoryQuery{Limit: 2})
	if got := ringMessages(first); got != "a1,b1" || first.AtEnd {
		t.Fatalf("first page: %q %+v", got, first)
	}
	rest := s.ReadMemory(MemoryQuery{After: first.Next, Limit: 256})
	if got := ringMessages(rest); got != "a2,b2,a3,b-trusted" || !rest.AtEnd {
		t.Fatalf("continued page: %q %+v", got, rest)
	}
	end := s.ReadMemory(MemoryQuery{FromEnd: true})
	if len(end.Records) != 0 || !end.AtEnd || end.Next != rest.Next {
		t.Fatalf("end: %+v want next %d", end, rest.Next)
	}
}

// A ring that gives up records a reader has not reached reports it as missed,
// and the reader continues from the oldest record still held.
func TestReadMemoryReportsRecordsThatLeftTheRing(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{RingPerApplication: 4096})
	a := tierEmitter(t, "a")
	if err := s.AdmitAttributed(tierRecord(LevelInfo, "start"), a); err != nil {
		t.Fatal(err)
	}
	cursor := s.ReadMemory(MemoryQuery{Limit: 256}).Next
	for i := 0; i < 200; i++ {
		if err := s.AdmitAttributed(tierRecord(LevelInfo, "flood"), a); err != nil {
			t.Fatal(err)
		}
	}
	page := s.ReadMemory(MemoryQuery{After: cursor, Limit: 256})
	if len(page.MissedFrom) != 1 || page.MissedFrom[0].Program != a.Program || len(page.Records) == 0 || len(page.Records) >= 200 || !page.AtEnd {
		t.Fatalf("flooded ring: %d records missed=%v at_end=%v", len(page.Records), page.MissedFrom, page.AtEnd)
	}
	if again := s.ReadMemory(MemoryQuery{After: page.Next, Limit: 256}); len(again.MissedFrom) != 0 || len(again.Records) != 0 {
		t.Fatalf("caught-up reader: %+v", again)
	}
}

// A waiter on the memory gate wakes when a record enters a ring.
func TestMemoryGateWakesOnAdmission(t *testing.T) {
	s, _ := openTiered(t, filepath.Join(t.TempDir(), "records.jsonl"), 64<<20, TierPolicy{})
	a := tierEmitter(t, "a")
	after := s.ReadMemory(MemoryQuery{FromEnd: true}).Next
	go func() {
		time.Sleep(50 * time.Millisecond)
		_ = s.AdmitAttributed(tierRecord(LevelDebug, "late"), a)
	}()
	var page MemoryPage
	started := time.Now()
	outcome, err := s.MemoryGate().Wait(context.Background(), 10*time.Second, watch.Probe{
		Read: func() (bool, error) {
			page = s.ReadMemory(MemoryQuery{After: after, Limit: 256})
			return len(page.Records) > 0, nil
		},
		Recheck: func() error { return nil },
	})
	if err != nil || outcome != watch.Answered || ringMessages(page) != "late" || time.Since(started) > 5*time.Second {
		t.Fatalf("wait: %v %v %q after %v", outcome, err, ringMessages(page), time.Since(started))
	}
}
