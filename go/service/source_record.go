package service

import (
	"strings"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// sourceRecord builds the record a source page carries for one native entry
// of sourceID. Native text arrives in whatever encoding the platform log
// holds, and a native clock can name any instant. The record is repaired the
// way the generated encoder requires before it is sized or sent: every string
// is valid UTF-8, with U+FFFD for each invalid sequence, and the time is a
// contract timestamp of years 0001 through 9999, the zero instant when the
// native time does not parse. Sensitive attribute fields are dropped. The
// caller has already refused a record with OA identity or another schema.
func sourceRecord(sourceID string, entry SourceEntry) wire.SourceRecord {
	record := entry.Record
	record.Time = repairedTimestamp(record.Time)
	record.Msg = strings.ToValidUTF8(record.Msg, "�")
	record.Job = strings.ToValidUTF8(record.Job, "�")
	if record.Attrs != nil {
		attrs := make(map[string]string, len(record.Attrs))
		for name, value := range withoutSensitiveFields(record.Attrs) {
			attrs[strings.ToValidUTF8(name, "�")] = strings.ToValidUTF8(value, "�")
		}
		record.Attrs = attrs
	}
	out := wire.SourceRecord{SourceID: strings.ToValidUTF8(sourceID, "�"), Record: record}
	if entry.Producer != nil {
		producer := *entry.Producer
		producer.Provider = strings.ToValidUTF8(producer.Provider, "�")
		producer.Program = strings.ToValidUTF8(producer.Program, "�")
		producer.Exe = strings.ToValidUTF8(producer.Exe, "�")
		producer.User = strings.ToValidUTF8(producer.User, "�")
		out.Producer = &producer
	}
	return out
}

// repairedTimestamp returns value as the contract's UTC timestamp, clamped
// into years 0001 through 9999.
func repairedTimestamp(value string) string {
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return wire.FormatTimestamp(time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC))
	}
	at = at.UTC()
	if first := time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC); at.Before(first) {
		return wire.FormatTimestamp(first)
	}
	if last := time.Date(9999, time.December, 31, 23, 59, 59, 999999000, time.UTC); at.After(last) {
		return wire.FormatTimestamp(last)
	}
	return wire.FormatTimestamp(at)
}

// sourceRecordSize is a repaired record's generated wire size, its newline
// included, which source page byte limits count.
func sourceRecordSize(record *wire.SourceRecord) int64 {
	return int64(len(wire.EncodeSourceRecord(record)))
}
