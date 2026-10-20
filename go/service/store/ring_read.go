package store

import (
	"crypto/rand"
	"encoding/hex"

	"os"
	"sort"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// ringScanLimit bounds the ring entries one read examines per application,
// so a selective read of a full ring returns finite progress.
const ringScanLimit = 4096

// MemoryQuery selects records from a tiered store's memory rings (reader@2
// ReadMemory, ruling A3).
type MemoryQuery struct {
	// After is the sequence number the reader has seen: 0 starts at the
	// oldest record held. FromEnd ignores After and returns the current end.
	After   uint64
	FromEnd bool
	// Select admits an entry by its emitter. Nil admits every entry.
	Select func(Emitter) bool
	// MemoryOnly keeps only entries the store did not persist at admission.
	MemoryOnly bool
	// Limit bounds the returned records (1 or more).
	Limit int
}

// MemoryRecord is one ring entry a read returns, as the wire record a
// reader of retained history would decode.
type MemoryRecord struct {
	Record  wire.Record
	Emitter Emitter
	Seq     uint64
}

// MemoryPage is one read of the memory rings, oldest first. Next is the
// sequence number to continue after; every selected entry up to Next is in
// Records. MissedFrom names each selected application whose ring gave up an
// entry newer than After.
type MemoryPage struct {
	Records    []MemoryRecord
	Next       uint64
	AtEnd      bool
	MissedFrom []Emitter
}

func newRingInstance() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return hex.EncodeToString([]byte(os.Args[0]))
	}
	return hex.EncodeToString(b[:])
}

// read returns the selected ring entries after q.After in sequence order.
func (e *tierEngine) read(q MemoryQuery) MemoryPage {
	e.mu.Lock()
	defer e.mu.Unlock()
	end := e.seq
	if q.FromEnd || q.After >= end {
		return MemoryPage{Next: max(end, q.After), AtEnd: true}
	}
	limit := max(q.Limit, 1)
	selected := func(em Emitter) bool { return q.Select == nil || q.Select(em) }
	var page MemoryPage
	upTo := end
	var found []MemoryRecord
	for _, a := range e.apps {
		if a.lostThrough > q.After && selected(a.emitter) {
			page.MissedFrom = append(page.MissedFrom, a.emitter)
		}
		i := sort.Search(len(a.ring), func(i int) bool { return a.ring[i].seq > q.After })
		scanned, matched := 0, 0
		for ; i < len(a.ring) && a.ring[i].seq <= upTo; i++ {
			if scanned == ringScanLimit {
				upTo = min(upTo, a.ring[i-1].seq)
				break
			}
			scanned++
			entry := &a.ring[i]
			if q.MemoryOnly && entry.persisted || !selected(entry.emitter) {
				continue
			}
			record, ok := wireRecord(entry.record)
			if !ok {
				continue
			}
			found = append(found, MemoryRecord{Record: record, Emitter: entry.emitter, Seq: entry.seq})
			if matched++; matched == limit {
				upTo = min(upTo, entry.seq)
				break
			}
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Seq < found[j].Seq })
	for _, record := range found {
		if record.Seq > upTo {
			break
		}
		if len(page.Records) == limit {
			upTo = page.Records[limit-1].Seq
			break
		}
		page.Records = append(page.Records, record)
	}
	page.Next = upTo
	page.AtEnd = upTo == end
	return page
}

// wireRecord is r as its encoded form decodes.
func wireRecord(r Record) (wire.Record, bool) {
	encoded, err := r.Encode()
	if err != nil {
		return wire.Record{}, false
	}
	decoded, err := wire.Decode(encoded)
	if err != nil {
		return wire.Record{}, false
	}
	return *decoded, true
}

// remember puts a record the store wrote directly into its emitter's ring as
// persisted, so the ring holds every recent record of that program.
func (e *tierEngine) remember(r Record, em Emitter) {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.app(em)
	now := e.p.Now()
	e.pushRingLocked(a, r, now)
	a.ring[len(a.ring)-1].persisted = true
	e.linkLocked(em, now)
}

// MemoryAvailable reports whether the store keeps application records in
// memory rings that ReadMemory serves.
func (s *FileSink) MemoryAvailable() bool { return s.tiered != nil }

// MemoryInstance names the memory rings' sequence. A restarted store has a
// new instance, and cursors of the old one no longer apply.
func (s *FileSink) MemoryInstance() string {
	if s.tiered == nil {
		return ""
	}
	return s.tiered.engine.instance
}

// MemoryGate wakes memory readers whenever a record enters a ring.
func (s *FileSink) MemoryGate() *watch.Gate {
	if s.tiered == nil {
		return nil
	}
	return s.tiered.memory
}

// ReadMemory reads the memory rings. A store without rings returns an empty
// page at its end.
func (s *FileSink) ReadMemory(q MemoryQuery) MemoryPage {
	if s.tiered == nil {
		return MemoryPage{AtEnd: true}
	}
	return s.tiered.engine.read(q)
}
