package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// The macOS unified log source (macos/oslog) runs the fixed program
// /usr/bin/log as "log show --style ndjson" through the native command
// runner. Formatted UTC times are its only variable arguments. The parser
// and the source carry no build tag; native_sources_darwin.go registers it.

const (
	oslogSourceID = "macos/oslog"
	// oslogTimeLayout is the time format "log show --start/--end" accepts
	// ("%Y-%m-%d %H:%M:%S%z"), in whole seconds. Parsing an entry's
	// timestamp with it accepts the fraction after the seconds.
	oslogTimeLayout = "2006-01-02 15:04:05-0700"

	oslogMessageLimit = 16 << 10
	oslogFieldLimit   = 1 << 10
	oslogLineLimit    = 1 << 20
	// oslogMaxRuns bounds the log show runs of one newest-first window.
	oslogMaxRuns = 32
	// oslogFirstSpan is the first slice a newest-first window reads; a busy
	// Mac writes about 400 KB of default-level entries per second.
	oslogFirstSpan = 5 * time.Second
	// oslogCurrentLookback is how far back CurrentCursor looks for an anchor.
	oslogCurrentLookback = 24 * time.Hour
)

var errOSLogPageBound = errors.New("logging source: unified log page exceeds the output bound")

type oslogSource struct {
	runner   nativeCommandRunner
	now      func() time.Time
	pathOnce sync.Once
	path     string
	pathErr  error
}

func newOSLogSource(runner nativeCommandRunner) *oslogSource {
	return &oslogSource{runner: runner, now: time.Now}
}

func (s *oslogSource) ID() string { return oslogSourceID }

func (s *oslogSource) Describe(context.Context) (wire.SourceDescriptor, error) {
	if _, err := s.resolvePath(); err != nil {
		return wire.SourceDescriptor{}, err
	}
	return wire.SourceDescriptor{ID: oslogSourceID, Availability: wire.SourceAvailabilityAvailable, Limitations: []wire.SourceLimitation{
		wire.SourceLimitationRetention, wire.SourceLimitationNativeRedaction, wire.SourceLimitationCollectionPolicy, wire.SourceLimitationNativeAccess,
	}}, nil
}

// follow runs "log stream", the unified log's own live view, and wakes on
// every output it writes.
func (s *oslogSource) follow(ctx context.Context, changed func(), ended func(error)) (func(), error) {
	path, err := s.resolvePath()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return followNativeCommand(s.runner, path, []string{"stream", "--style", "ndjson"}, changed, ended)
}

func (s *oslogSource) resolvePath() (string, error) {
	s.pathOnce.Do(func() {
		if s.path != "" {
			return
		}
		path, err := s.runner.CommandPath("log")
		if err != nil {
			s.pathErr = fmt.Errorf("macOS log tool unavailable: %w", err)
			return
		}
		s.path = path
	})
	return s.path, s.pathErr
}

// Read returns entries after cursor, oldest first. The cursor is the last
// entry's time in microseconds, how many entries at that time were read and
// a hash of them; a read that no longer finds them returns gap.
func (s *oslogSource) Read(ctx context.Context, cursor string, maxRecords, maxBytes int64) (NativePage, error) {
	path, err := s.resolvePath()
	if err != nil {
		return NativePage{}, err
	}
	args := []string{"show", "--style", "ndjson"}
	var position oslogPosition
	if cursor != "" {
		position, err = decodeOSLogCursor(cursor)
		if err != nil {
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
		args = append(args, "--start", oslogTime(time.UnixMicro(position.micros)))
	}
	entries, truncated, err := s.show(ctx, path, args)
	if err != nil {
		return NativePage{}, err
	}
	next := 0
	if cursor != "" {
		for next < len(entries) && entries[next].micros < position.micros {
			next++
		}
		same := next
		for same < len(entries) && entries[same].micros == position.micros {
			same++
		}
		if same-next < position.count {
			if truncated && same == len(entries) {
				return NativePage{}, errOSLogPageBound
			}
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
		if oslogGroupHash(entries[next:next+position.count]) != position.hash {
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
		next += position.count
	}
	rest := entries[next:]
	if int64(len(rest)) > maxRecords+1 {
		rest = rest[:maxRecords+1]
	}
	if truncated && len(rest) == 0 {
		return NativePage{}, errOSLogPageBound
	}
	candidates := make([]nativeSourceEntry, len(rest))
	for i, entry := range rest {
		candidates[i] = nativeSourceEntry{entry: entry.entry, cursor: oslogCursorAfter(entries, next+i)}
	}
	page := boundedNativePage(oslogSourceID, candidates, cursor, maxRecords, maxBytes)
	if truncated {
		page.AtEnd = false
	}
	return page, nil
}

// CurrentCursor anchors on the newest entry of the last day, with every
// entry at its time read. Without one it is the current time with nothing
// read at it.
func (s *oslogSource) CurrentCursor(ctx context.Context) (string, error) {
	path, err := s.resolvePath()
	if err != nil {
		return "", err
	}
	now := s.now()
	newest, _, err := s.newest(ctx, path, now.Add(-oslogCurrentLookback), now, 1)
	if err != nil {
		return "", err
	}
	if len(newest) == 0 {
		return encodeOSLogCursor(oslogPosition{micros: now.UnixMicro(), hash: oslogGroupHash(nil)}), nil
	}
	at := time.UnixMicro(newest[0].micros)
	entries, truncated, err := s.show(ctx, path, oslogWindowArgs(at, at))
	if err != nil {
		return "", err
	}
	last := -1
	for i, entry := range entries {
		if entry.micros == newest[0].micros {
			last = i
		}
	}
	if last < 0 || truncated && last == len(entries)-1 {
		// The anchor moved or its second exceeds the bound: everything up to
		// its time counts as read.
		return encodeOSLogCursor(oslogPosition{micros: newest[0].micros + 1, hash: oslogGroupHash(nil)}), nil
	}
	return oslogCursorAfter(entries, last), nil
}

// readWindow reads [from, to] oldest first from one log show run, or newest
// first by walking back from to in slices sized to the output bound.
func (s *oslogSource) readWindow(ctx context.Context, from, to time.Time, newestFirst bool, limit int) ([]SourceEntry, bool, error) {
	if err := validWindow(from, to, limit); err != nil {
		return nil, false, err
	}
	path, err := s.resolvePath()
	if err != nil {
		return nil, false, err
	}
	var found []oslogEntry
	var cut bool
	if newestFirst {
		found, cut, err = s.newest(ctx, path, from, to, limit)
		if err != nil {
			return nil, false, err
		}
	} else {
		var entries []oslogEntry
		entries, cut, err = s.show(ctx, path, oslogWindowArgs(from, to))
		if err != nil {
			return nil, false, err
		}
		for _, entry := range entries {
			if entry.at(from, to) {
				found = append(found, entry)
				if len(found) == limit {
					cut = false
					break
				}
			}
		}
	}
	result := make([]SourceEntry, len(found))
	for i, entry := range found {
		result[i] = windowEntry(entry.entry)
	}
	return result, cut, nil
}

// newest walks back from to: each run reads one slice ending where the last
// began, halving the slice when the output bound cuts it and doubling it
// while slices come back sparse. cut reports a one-second slice the bound
// still cut, which ends the walk before the window's start.
func (s *oslogSource) newest(ctx context.Context, path string, from, to time.Time, limit int) ([]oslogEntry, bool, error) {
	var result []oslogEntry
	edge, first := to, true
	span := oslogFirstSpan
	for run := 0; len(result) < limit && run < oslogMaxRuns; run++ {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		start := edge.Add(-span)
		if start.Before(from) {
			start = from
		}
		entries, truncated, err := s.show(ctx, path, oslogWindowArgs(start, edge))
		if err != nil {
			return nil, false, err
		}
		if truncated && span > time.Second {
			span /= 2
			continue
		}
		var kept []oslogEntry
		for _, entry := range entries {
			if entry.at(start, edge) && (first || time.UnixMicro(entry.micros).Before(edge)) {
				kept = append(kept, entry)
			}
		}
		for i := len(kept) - 1; i >= 0 && len(result) < limit; i-- {
			result = append(result, kept[i])
		}
		if truncated {
			// A second beyond the bound keeps its readable prefix and ends
			// the walk.
			return result, len(result) < limit, nil
		}
		if !start.After(from) {
			return result, false, nil
		}
		edge, first = start, false
		if 2*len(kept) < limit-len(result) && span < oslogCurrentLookback {
			span *= 2
		}
	}
	// The limit, or the run bound before the window's start.
	return result, len(result) < limit, nil
}

func (s *oslogSource) show(ctx context.Context, path string, args []string) ([]oslogEntry, bool, error) {
	output, err := s.runner.Run(ctx, path, args...)
	truncated := errors.Is(err, errNativeOutputLimit)
	if truncated {
		output, err = completeLines(output), nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, oslogCommandError(err)
	}
	return parseOSLog(output), truncated, nil
}

func oslogTime(t time.Time) string {
	return t.UTC().Format(oslogTimeLayout)
}

// oslogWindowArgs covers [from, to] in whole seconds; callers keep the
// entries exactly inside.
func oslogWindowArgs(from, to time.Time) []string {
	end := to.UTC().Truncate(time.Second).Add(time.Second)
	return []string{"show", "--style", "ndjson", "--start", oslogTime(from), "--end", oslogTime(end)}
}

func oslogCommandError(err error) error {
	text := strings.ToLower(err.Error())
	for _, marker := range []string{"must be admin", "not permitted", "permission denied", "not authorized", "access denied"} {
		if strings.Contains(text, marker) {
			return fmt.Errorf("%w: %v", ErrSourcePermissionDenied, err)
		}
	}
	return err
}

// oslogEntry is one parsed unified log entry: its time, the hash of its
// line (the cursor's identity) and its normalized form.
type oslogEntry struct {
	micros int64
	key    [sha256.Size]byte
	entry  SourceEntry
}

func (e oslogEntry) at(from, to time.Time) bool {
	t := time.UnixMicro(e.micros)
	return !t.Before(from) && !t.After(to)
}

type oslogLine struct {
	Timestamp          string      `json:"timestamp"`
	MessageType        string      `json:"messageType"`
	EventType          string      `json:"eventType"`
	EventMessage       string      `json:"eventMessage"`
	Subsystem          string      `json:"subsystem"`
	Category           string      `json:"category"`
	ProcessImagePath   string      `json:"processImagePath"`
	SenderImagePath    string      `json:"senderImagePath"`
	BootUUID           string      `json:"bootUUID"`
	ProcessID          json.Number `json:"processID"`
	UserID             json.Number `json:"userID"`
	ThreadID           json.Number `json:"threadID"`
	TraceID            json.Number `json:"traceID"`
	ActivityIdentifier json.Number `json:"activityIdentifier"`
}

// parseOSLog reads log show's ndjson output into entries ordered by time.
// Lines that are not entries (the closing count object, blank or text
// lines), malformed lines and oversized lines are skipped.
func parseOSLog(output []byte) []oslogEntry {
	var entries []oslogEntry
	for len(output) > 0 {
		line := output
		if i := bytes.IndexByte(output, '\n'); i >= 0 {
			line, output = output[:i], output[i+1:]
		} else {
			output = nil
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' || len(line) > oslogLineLimit {
			continue
		}
		if entry, ok := parseOSLogLine(line); ok {
			entries = append(entries, entry)
		}
	}
	sort.SliceStable(entries, func(i, j int) bool { return entries[i].micros < entries[j].micros })
	return entries
}

func parseOSLogLine(line []byte) (oslogEntry, bool) {
	var fields oslogLine
	if err := json.Unmarshal(line, &fields); err != nil || fields.Timestamp == "" {
		return oslogEntry{}, false
	}
	at, err := time.Parse(oslogTimeLayout, fields.Timestamp)
	if err != nil || at.Year() < 1970 || at.Year() > 9999 {
		return oslogEntry{}, false
	}
	at = at.UTC()
	level := int64(5)
	switch fields.MessageType {
	case "Fault":
		level = 2
	case "Error":
		level = 3
	case "Info":
		level = 6
	case "Debug":
		level = 7
	}
	attrs := map[string]string{}
	for name, value := range map[string]string{
		"SUBSYSTEM":         fields.Subsystem,
		"CATEGORY":          fields.Category,
		"MESSAGE_TYPE":      fields.MessageType,
		"EVENT_TYPE":        fields.EventType,
		"SENDER_IMAGE_PATH": fields.SenderImagePath,
		"BOOT_UUID":         fields.BootUUID,
		"THREAD_ID":         fields.ThreadID.String(),
		"TRACE_ID":          fields.TraceID.String(),
		"ACTIVITY_ID":       fields.ActivityIdentifier.String(),
	} {
		if value != "" && value != "0" {
			attrs[name] = oslogBounded(value, oslogFieldLimit)
		}
	}
	exe := oslogBounded(fields.ProcessImagePath, oslogFieldLimit)
	producer := &wire.ProducerClaim{Provider: oslogBounded(fields.SenderImagePath, oslogFieldLimit), Exe: exe, UID: -1, GID: -1}
	if exe != "" {
		producer.Program = path.Base(exe)
	}
	if pid, err := strconv.ParseInt(fields.ProcessID.String(), 10, 64); err == nil {
		producer.PID = pid
	}
	if uid, err := strconv.ParseInt(fields.UserID.String(), 10, 64); err == nil {
		producer.UID = uid
	}
	entry := oslogEntry{micros: at.UnixMicro(), key: sha256.Sum256(line)}
	entry.entry = SourceEntry{
		Record:   wire.Record{Schema: 1, Time: at.Format(time.RFC3339Nano), Level: level, Msg: oslogBounded(fields.EventMessage, oslogMessageLimit), Attrs: attrs},
		Producer: producer,
	}
	return entry, true
}

// oslogBounded is value as valid UTF-8 cut to at most limit bytes on a
// character boundary.
func oslogBounded(value string, limit int) string {
	value = strings.ToValidUTF8(value, "�")
	if len(value) <= limit {
		return value
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut]
}

// oslogPosition is a decoded cursor: every entry before micros was read,
// and the first count entries at micros, whose keys hash to hash.
type oslogPosition struct {
	micros int64
	count  int
	hash   string
}

func encodeOSLogCursor(p oslogPosition) string {
	return strconv.FormatInt(p.micros, 10) + ":" + strconv.Itoa(p.count) + ":" + p.hash
}

func decodeOSLogCursor(value string) (oslogPosition, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 3 || len(parts[2]) != 2*sha256.Size {
		return oslogPosition{}, errors.New("invalid unified log cursor")
	}
	micros, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || micros <= 0 || parts[0] != strconv.FormatInt(micros, 10) {
		return oslogPosition{}, errors.New("invalid unified log cursor time")
	}
	count, err := strconv.Atoi(parts[1])
	if err != nil || count < 0 || count > 1<<20 || parts[1] != strconv.Itoa(count) {
		return oslogPosition{}, errors.New("invalid unified log cursor count")
	}
	if _, err := hex.DecodeString(parts[2]); err != nil || strings.ToLower(parts[2]) != parts[2] {
		return oslogPosition{}, errors.New("invalid unified log cursor hash")
	}
	return oslogPosition{micros: micros, count: count, hash: parts[2]}, nil
}

func oslogGroupHash(entries []oslogEntry) string {
	hash := sha256.New()
	for _, entry := range entries {
		hash.Write(entry.key[:])
	}
	return hex.EncodeToString(hash.Sum(nil))
}

// oslogCursorAfter is the cursor once entries[i] and every entry before it
// were read; entries is ordered by time.
func oslogCursorAfter(entries []oslogEntry, i int) string {
	start := i
	for start > 0 && entries[start-1].micros == entries[i].micros {
		start--
	}
	return encodeOSLogCursor(oslogPosition{micros: entries[i].micros, count: i - start + 1, hash: oslogGroupHash(entries[start : i+1])})
}
