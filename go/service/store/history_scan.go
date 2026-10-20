package store

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	cursorcodec "github.com/openabstractions/abstraction-watch/go/cursor"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/openabstractions/abstraction-identity/fileid"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

const MaxHistoryScanRows = 256
const MaxHistoryScanBytes = 1 << 20

// HistoryRow is a copied physical row from the owned provider. Positions are
// native provider continuations; the receiving @2 service seals them.
type HistoryRow struct {
	Record         wire.Record
	Emitter        *Emitter
	InvalidEmitter bool
	Before, After  string
}
type HistoryScan struct {
	Outcome     wire.PageOutcome
	Rows        []HistoryRow
	Start, Next string
	// SkipTo is a native position after the known physical gap. Invalid or
	// foreign positions have no continuation.
	SkipTo string
	AtEnd  bool
	// KnownGap reports a physical gap the store knows about when this scan
	// ends. False does not establish that unread history is healthy.
	KnownGap bool
}

func (s *FileSink) ApplicationHistoryAvailable() bool { return s.retention != nil }

func (s *FileSink) ScanApplicationHistory(cursor string) (HistoryScan, error) {
	s.mu.Lock()
	defer s.unlockTieredDiagnostics()
	if s.retention == nil {
		return HistoryScan{Outcome: wire.PageOutcomeUnsupported}, nil
	}
	scan, err := s.scanHistoryLocked(cursor, MaxHistoryScanRows, MaxHistoryScanBytes, 0)
	if err == nil {
		scan.KnownGap = s.knownGapLocked()
	}
	return scan, err
}

func (s *FileSink) knownGapLocked() bool {
	if s.historyClosed || s.tiered == nil && s.f == nil || s.retention == nil {
		return false
	}
	activeBase := s.retention.base
	if t := s.tiered; t != nil {
		if t.legacyPending {
			return true
		}
		// The logical end survives when the tier cannot open an append file.
		activeBase = t.activeBase
	}
	var end int64
	for i, segment := range s.retention.segments {
		if segment.blocked || i > 0 && end < segment.base {
			return true
		}
		end = segment.base + segment.size
	}
	return len(s.retention.segments) > 0 && end < activeBase
}

func (s *FileSink) scanHistoryLocked(cursor string, rowLimit, byteLimit int, projectionBytes int64) (HistoryScan, error) {
	refuse := func(out wire.PageOutcome) (HistoryScan, error) { return HistoryScan{Outcome: out}, nil }
	if s.historyClosed || s.tiered == nil && s.f == nil {
		return refuse(wire.PageOutcomeUnavailable)
	}
	if s.historyEpoch == "" {
		var key [16]byte
		if _, err := rand.Read(key[:]); err != nil {
			return refuse(wire.PageOutcomeUnavailable)
		}
		s.historyEpoch = hex.EncodeToString(key[:])
	}
	position := s.historyPosition
	offset := int64(0)
	if cursor != "" && cursor != EndCursor {
		envelope, ok := (cursorcodec.Codec{Separator: ":"}).Parse(cursor)
		if !ok || !envelope.Bound(s.historyEpoch, "") {
			return refuse(wire.PageOutcomeGap)
		}
		var err error
		offset, err = strconv.ParseInt(envelope.Payload, 10, 64)
		if err != nil || offset < 0 || strconv.FormatInt(offset, 10) != envelope.Payload {
			return refuse(wire.PageOutcomeGap)
		}
	}
	segments, outcome := s.historySegmentsLocked()
	if outcome != wire.PageOutcomePage {
		return refuse(outcome)
	}
	earliest := segments[0].base
	last := segments[len(segments)-1]
	end := last.base + last.size
	if cursor == "" {
		offset = earliest
	} else if cursor == EndCursor {
		offset = end
	}
	if offset > end {
		return refuse(wire.PageOutcomeGap)
	}
	legacyPending := s.tiered != nil && s.tiered.legacyPending
	if offset == end && legacyPending {
		// The known completed prefix cannot certify the unadmitted legacy tail.
		return refuse(wire.PageOutcomeGap)
	}
	gap := func(next int) (HistoryScan, error) {
		// Coalesce absent positions and segments already known to be blocked.
		// The active segment is last and always readable from memory in a
		// tiered store. The destination itself is not opened here.
		for segments[next].blocked && next < len(segments)-1 {
			next++
		}
		result := HistoryScan{Outcome: wire.PageOutcomeGap}
		if segments[next].base > offset {
			result.Start = position(offset)
			result.SkipTo = position(segments[next].base)
		}
		return result, nil
	}
	if offset < earliest {
		return gap(0)
	}
	scan := HistoryScan{Outcome: wire.PageOutcomePage, Start: position(offset), Rows: []HistoryRow{}}
	scanned := 0
	var projected int64
	for i, segment := range segments {
		segmentEnd := segment.base + segment.size
		if offset > segmentEnd || offset == segmentEnd && i < len(segments)-1 {
			continue
		}
		if offset < segment.base || segment.blocked {
			if len(scan.Rows) > 0 {
				break
			}
			return gap(i)
		}
		f, closeContent, err := s.contentLocked(segment, i == len(segments)-1)
		if err != nil {
			archived := i+1 < len(segments)
			if archived && (s.markArchivedPlainGapLocked(i, err) || errors.Is(err, errSegmentUnreadable)) {
				if len(scan.Rows) > 0 {
					// The next scan observes the gap at the unread position.
					break
				}
				return gap(i + 1)
			}
			switch {
			case errors.Is(err, errSegmentGap):
				return refuse(wire.PageOutcomeGap)
			case errors.Is(err, errSegmentCorrupt):
				return refuse(wire.PageOutcomeCorrupt)
			}
			return refuse(wire.PageOutcomeUnavailable)
		}
		closeRefusal := func(outcome wire.PageOutcome) (HistoryScan, error) {
			return HistoryScan{Outcome: outcome}, closeContent()
		}
		local := offset - segment.base
		if local > 0 {
			var prev [1]byte
			if _, err = f.ReadAt(prev[:], local-1); err != nil || prev[0] != '\n' {
				return closeRefusal(wire.PageOutcomeGap)
			}
		}
		for offset < segmentEnd && len(scan.Rows) < rowLimit {
			// A tiered store's compaction leaves newline runs where it
			// removed rows, so every other row keeps its position.
			if s.tiered != nil {
				blank := blankRun(f, local, segmentEnd-offset)
				offset += blank
				local += blank
				if offset == segmentEnd {
					break
				}
			}
			available := int64(byteLimit - scanned)
			if available == 0 {
				break
			}
			physicalCap := 65536
			if s.retention != nil {
				physicalCap = MaxHistoryScanBytes
			}
			remaining := min(segmentEnd-offset, int64(physicalCap)+1, available)
			line, err := bufio.NewReader(io.NewSectionReader(f, local, remaining)).ReadBytes('\n')
			if len(line) > physicalCap {
				return closeRefusal(wire.PageOutcomeRecordTooLarge)
			}
			if err != nil {
				// Exhausting this call's physical byte budget keeps the complete
				// row for the next call; even the partial read stays in the bound.
				if errors.Is(err, io.EOF) && remaining == available && remaining < segmentEnd-offset {
					if len(scan.Rows) > 0 {
						break
					}
					// No partial-row cursor is exposed. A first row beyond the
					// physical work budget is unavailable through this profile.
					return closeRefusal(wire.PageOutcomeRecordTooLarge)
				}
				return closeRefusal(wire.PageOutcomeCorrupt)
			}
			record, emitter, invalid, err := decodeStoredRow(line, s.retention != nil)
			if err != nil {
				return closeRefusal(wire.PageOutcomeCorrupt)
			}
			// The legacy unfiltered projection stops at its output quota, as
			// before @2. Scoped callers defer quotas until after authorization.
			if projectionBytes > 0 {
				size := int64(len(wire.Encode(&record)))
				if projected+size > projectionBytes {
					if len(scan.Rows) == 0 {
						return closeRefusal(wire.PageOutcomeRecordTooLarge)
					}
					break
				}
				projected += size
			}
			row := HistoryRow{Record: record, Emitter: emitter, InvalidEmitter: invalid, Before: position(offset)}
			offset += int64(len(line))
			local += int64(len(line))
			scanned += len(line)
			row.After = position(offset)
			scan.Rows = append(scan.Rows, row)
		}
		if err = closeContent(); err != nil {
			return HistoryScan{Outcome: wire.PageOutcomeUnavailable}, err
		}
		if offset < segmentEnd || len(scan.Rows) >= rowLimit {
			break
		}
	}
	scan.Next = position(offset)
	scan.AtEnd = offset == end && !legacyPending
	return scan, nil
}

func (s *FileSink) historyPosition(offset int64) string {
	return (cursorcodec.Codec{Separator: ":"}).Encode(cursorcodec.Envelope{Epoch: s.historyEpoch, Payload: strconv.FormatInt(offset, 10)})
}

// historySegmentsLocked lists the retained segments, oldest first, with the
// active file last.
func (s *FileSink) historySegmentsLocked() ([]historySegment, wire.PageOutcome) {
	if s.retention == nil {
		info, key, err := heldSegment(s.f)
		if err != nil {
			return nil, wire.PageOutcomeUnavailable
		}
		return []historySegment{{name: s.path, info: info, key: key, size: info.Size()}}, wire.PageOutcomePage
	}
	segments := append([]historySegment(nil), s.retention.segments...)
	if t := s.tiered; t != nil {
		// Read only the active writer's confirmed prefix. Even with no
		// append handle, this end position and the completed files can be read.
		return append(segments, historySegment{base: t.activeBase, size: int64(len(t.activePlain)), gz: true}), wire.PageOutcomePage
	}
	if err := s.collectRetainedLocked(0); err != nil {
		if errors.Is(err, errRetainedHistoryChanged) || errors.Is(err, os.ErrNotExist) {
			return nil, wire.PageOutcomeGap
		}
		return nil, wire.PageOutcomeUnavailable
	}
	segments = append(segments[:0], s.retention.segments...)
	info, key, err := s.activeRetainedInfoLocked()
	if err != nil || s.retention.base > (1<<63-1)-info.Size() {
		return nil, wire.PageOutcomeUnavailable
	}
	return append(segments, historySegment{name: s.retention.name, base: s.retention.base, info: info, key: key, size: info.Size()}), wire.PageOutcomePage
}

func (s *FileSink) openHistorySegmentLocked(segment historySegment, active bool) (*os.File, error) {
	switch {
	case s.retention == nil:
		return os.Open(s.path)
	case active && s.tiered == nil:
		return s.retention.root.Open(segment.name)
	default:
		return s.retention.archive.Open(segment.name)
	}
}

// The scan and seek rosters copy archived entries in live order under the lock.
func (s *FileSink) markArchivedPlainGapLocked(i int, err error) bool {
	segment := &s.retention.segments[i]
	if segment.gz || !errors.Is(err, errSegmentGap) {
		return false
	}
	segment.blocked = true
	return true
}

// seekSlack starts a time seek this much earlier, so rows written slightly
// out of clock order around since are still scanned and filtered.
const seekSlack = time.Minute

// SeekApplicationHistory returns a native position at a row start from which a
// scan reaches every row written at or after since (LOG-P9). Retained segments
// last written before since are skipped by their modification time; inside
// the first remaining segment a bounded binary search on the sink-written
// instant (_oa_at, set under the append lock) places the position at a row
// appended more than seekSlack before since. A row without that instant, from
// an earlier runtime, is placed by its record time. Rows are still filtered by
// record time after the seek. Gap and unavailable follow the scan.
func (s *FileSink) SeekApplicationHistory(since time.Time) (string, wire.PageOutcome) {
	s.mu.Lock()
	defer s.unlockTieredDiagnostics()
	if s.retention == nil {
		return "", wire.PageOutcomeUnsupported
	}
	if s.historyClosed || s.tiered == nil && s.f == nil {
		return "", wire.PageOutcomeUnavailable
	}
	if s.historyEpoch == "" {
		var key [16]byte
		if _, err := rand.Read(key[:]); err != nil {
			return "", wire.PageOutcomeUnavailable
		}
		s.historyEpoch = hex.EncodeToString(key[:])
	}
	segments, outcome := s.historySegmentsLocked()
	if outcome != wire.PageOutcomePage {
		return "", outcome
	}
	target := since.Add(-seekSlack)
	i := 0
	for i < len(segments)-1 && !segments[i].indexHeld && segments[i].info != nil && segments[i].info.ModTime().Before(target) {
		i++
	}
	segment := segments[i]
	if i > 0 {
		previousEnd := segments[i-1].base + segments[i-1].size
		if previousEnd < segment.base {
			// The removed files have no times left to seek. Start at the
			// physical hole between the timed neighbors and let the reader
			// keep applying its requested window to the later rows.
			return s.historyPosition(previousEnd), wire.PageOutcomeGap
		}
	}
	f, closeContent, err := s.contentLocked(segment, i == len(segments)-1)
	if err != nil {
		switch {
		case errors.Is(err, errSegmentUnreadable), i+1 < len(segments) && s.markArchivedPlainGapLocked(i, err):
			return s.historyPosition(segment.base), wire.PageOutcomeGap
		case errors.Is(err, errSegmentGap):
			return "", wire.PageOutcomeGap
		case errors.Is(err, errSegmentCorrupt):
			return "", wire.PageOutcomeCorrupt
		}
		return "", wire.PageOutcomeUnavailable
	}
	lo, hi := int64(0), segment.size
	for hi-lo > 4096 {
		mid := lo + (hi-lo)/2
		start, at, ok := rowTimeAfter(f, mid, hi)
		if ok && at.Before(target) {
			lo = start
		} else {
			hi = mid
		}
	}
	if err := closeContent(); err != nil {
		return "", wire.PageOutcomeUnavailable
	}
	return s.historyPosition(segment.base + lo), wire.PageOutcomePage
}

// rowTimeAfter finds the first row starting after offset-1 and before limit,
// and returns its start and sink-written instant.
func rowTimeAfter(f io.ReaderAt, offset, limit int64) (int64, time.Time, bool) {
	start := offset
	reader := bufio.NewReader(io.NewSectionReader(f, offset-1, limit-offset+1))
	if offset > 0 {
		skipped, err := reader.ReadBytes('\n')
		if err != nil {
			return 0, time.Time{}, false
		}
		start = offset - 1 + int64(len(skipped))
	}
	if start >= limit {
		return 0, time.Time{}, false
	}
	head := make([]byte, len(atPlaceholder)+1)
	n, err := f.ReadAt(head, start)
	if err != nil && err != io.EOF {
		return 0, time.Time{}, false
	}
	if at, ok := storedAt(head[:n]); ok {
		return start, at, true
	}
	// A row without a sink instant was written before this provider stamped
	// rows (an earlier runtime) or by an unattributed writer. Earlier rows can
	// only precede the first stamped row, so their record time places them.
	line, err := bufio.NewReader(io.NewSectionReader(f, start, min(limit-start, MaxHistoryScanBytes))).ReadBytes('\n')
	if err != nil {
		return 0, time.Time{}, false
	}
	var row struct {
		Time string `json:"time"`
	}
	if json.Unmarshal(line, &row) != nil {
		return 0, time.Time{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, row.Time)
	return start, at, err == nil
}

func (s *FileSink) readHistoryLocked(cursor string, maxRecords, maxBytes int64) (wire.Page, error) {
	refuse := func(out wire.PageOutcome) (wire.Page, error) {
		return wire.Page{Outcome: out, Records: []wire.Record{}, Next: cursor}, nil
	}
	if maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > 65536 {
		return refuse(wire.PageOutcomeInvalidRequest)
	}
	scan, err := s.scanHistoryLocked(cursor, int(maxRecords), MaxHistoryScanBytes, maxBytes)
	if err != nil {
		return wire.Page{}, err
	}
	if scan.Outcome != wire.PageOutcomePage {
		return refuse(scan.Outcome)
	}
	page := wire.Page{Outcome: wire.PageOutcomePage, Records: []wire.Record{}, Next: scan.Next, AtEnd: scan.AtEnd}
	used := int64(0)
	for _, row := range scan.Rows {
		size := int64(len(wire.Encode(&row.Record)))
		if used+size > maxBytes {
			if len(page.Records) == 0 {
				return refuse(wire.PageOutcomeRecordTooLarge)
			}
			page.Next = row.Before
			page.AtEnd = false
			break
		}
		page.Records = append(page.Records, row.Record)
		used += size
	}
	return page, nil
}

// heldBy reports whether f, opened on the segment's name, holds the file the
// listing recorded. The identity owner reads both keys from open handles
// (fileid.FileKeyOf, ID-F1). A rotation or a replacement since the listing
// makes it another file, and both history readers then answer a gap.
func (segment historySegment) heldBy(f *os.File) bool {
	key, err := fileid.FileKeyOf(f)
	return err == nil && segment.key != "" && key == segment.key
}

// heldSegment reads a segment's FileInfo and file key from the one open
// handle f, so both describe the file f holds whatever its name names now.
func heldSegment(f *os.File) (os.FileInfo, string, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	key, err := fileid.FileKeyOf(f)
	if err != nil {
		return nil, "", err
	}
	return info, key, nil
}

// entryKey reads the file key of the entry name in root from a handle opened
// on it. Callers refuse a link or another non-regular entry with Lstat first.
func entryKey(root *os.Root, name string) (string, error) {
	f, err := root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	return fileid.FileKeyOf(f)
}
