package service

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// The service cuts a 20 KiB record that arrives without the key as the
// generated writers cut it: on a character boundary, keeping the head, marked
// logging.truncated. A record a writer already cut and marked is stored as it
// arrived, uncut a second time (LOG-R8, LOG-S19, LOG-K6; rulings 2026-11-24
// generated-only 4(c) and generated-only-2 6(b)).
func TestServiceCutsAMessageOverMaxMessageBytes(t *testing.T) {
	sink, ep, _ := tieredHost(t, appPermit())
	limit := int(wire.MaxMessageBytes)
	if recordTextBytes != limit {
		t.Fatalf("the service cuts at %d bytes, max_message_bytes is %d", recordTextBytes, limit)
	}
	now := func() string { return time.Now().UTC().Format(time.RFC3339Nano) }
	client := wire.NewSinkClient(frameClient(ep))
	// A three-byte character straddles the bound.
	long := strings.Repeat("a", limit-1) + "€" + strings.Repeat("z", 20<<10-limit-2)
	if err := client.Write(wire.Record{Schema: 1, Time: now(), Level: 0, Msg: long}); err != nil {
		t.Fatal(err)
	}
	writerCut := strings.Repeat("b", limit)
	if err := client.Write(wire.Record{Schema: 1, Time: now(), Level: 0, Msg: writerCut, Attrs: map[string]string{"logging.truncated": "true"}}); err != nil {
		t.Fatal(err)
	}
	ring := waitRing(t, sink, 2)
	byHead := map[byte]string{}
	attrs := map[byte]map[string]string{}
	for _, row := range ring {
		if row.Record.Msg != "" {
			byHead[row.Record.Msg[0]] = row.Record.Msg
			attrs[row.Record.Msg[0]] = row.Record.Attrs
		}
	}
	if got := byHead['a']; got != strings.Repeat("a", limit-1) || !utf8.ValidString(got) || attrs['a']["logging.truncated"] != "true" {
		t.Fatalf("the long record: %d bytes, attrs %v", len(got), attrs['a'])
	}
	if got := byHead['b']; got != writerCut || attrs['b']["logging.truncated"] != "true" {
		t.Fatalf("the writer-cut record: %d bytes, attrs %v", len(got), attrs['b'])
	}
}
