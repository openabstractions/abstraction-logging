//go:build windows

package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// windowsEventSource reads one fixed Event Log channel through the Event
// Log API (wevtapi_windows.go).
type windowsEventSource struct {
	id      string
	channel string
	log     windowsEventLog
	// report receives one line per publisher whose message resources are
	// missing (setReport); noted holds the publishers already reported.
	report func(error)
	noted  sync.Map
}

// setReport is the logging host's line for a publisher whose messages
// cannot be formatted.
func (s *windowsEventSource) setReport(report func(error)) { s.report = report }

// noteUnformatted writes one line per publisher whose events read in the
// plain form "Windows event <id>: <data>".
func (s *windowsEventSource) noteUnformatted(publisher string, err error) {
	if s.report == nil {
		return
	}
	if _, seen := s.noted.LoadOrStore(publisher, true); seen {
		return
	}
	s.report(fmt.Errorf("logging source %s: messages of %q cannot be formatted, its events show their data: %w", s.id, publisher, err))
}

// nativePlatformSourceAdapters reads the Event Log in-process; Windows
// sources run no native command.
func nativePlatformSourceAdapters(nativeCommandRunner) map[string]SourceAdapter {
	result := make(map[string]SourceAdapter)
	for id, channel := range map[string]string{
		"windows/application": "Application",
		"windows/system":      "System",
		"windows/security":    "Security",
	} {
		result[id] = &windowsEventSource{id: id, channel: channel, log: wevtapiEventLog{}}
	}
	return result
}

func (s *windowsEventSource) ID() string { return s.id }

func (s *windowsEventSource) Describe(context.Context) (wire.SourceDescriptor, error) {
	if err := s.log.available(); err != nil {
		return wire.SourceDescriptor{}, err
	}
	return wire.SourceDescriptor{ID: s.id, Availability: wire.SourceAvailabilityAvailable, Limitations: []wire.SourceLimitation{
		wire.SourceLimitationRetention, wire.SourceLimitationCollectionPolicy, wire.SourceLimitationNativeAccess,
	}}, nil
}

func (s *windowsEventSource) Read(ctx context.Context, cursor string, maxRecords, maxBytes int64) (NativePage, error) {
	var after uint64
	if cursor != "" {
		var wantHash string
		var err error
		after, wantHash, err = decodeWindowsEventCursor(cursor)
		if err != nil {
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
		anchor, _, err := s.query(ctx, fmt.Sprintf("*[System[EventRecordID=%d]]", after), 1, false)
		if err != nil {
			return NativePage{}, err
		}
		if len(anchor) != 1 || anchor[0].cursorHash() != wantHash {
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
	}
	var query string
	if cursor != "" {
		query = fmt.Sprintf("*[System[EventRecordID>%d]]", after)
	}
	items, truncated, err := s.query(ctx, query, int(maxRecords+1), false)
	if err != nil {
		if errors.Is(err, errWindowsEventCorrupt) {
			return NativePage{Outcome: wire.PageOutcomeCorrupt}, nil
		}
		return NativePage{}, err
	}
	if truncated && len(items) == 0 {
		return NativePage{Outcome: wire.PageOutcomeRecordTooLarge}, nil
	}
	entries := make([]nativeSourceEntry, 0, len(items))
	for _, item := range items {
		entry, err := item.sourceEntry()
		if err != nil {
			return NativePage{Outcome: wire.PageOutcomeCorrupt}, nil
		}
		entries = append(entries, nativeSourceEntry{entry: entry, cursor: item.cursor()})
	}
	page := boundedNativePage(s.id, entries, cursor, maxRecords, maxBytes)
	if truncated {
		page.AtEnd = false
	}
	return page, nil
}

// windowsEventNotifier is an event log that can subscribe to a channel's
// future events (wevtapiEventLog.subscribe).
type windowsEventNotifier interface {
	subscribe(ctx context.Context, channel string, changed func(), ended func(error)) (stop func(), err error)
}

// follow waits on an Event Log subscription to the channel (FollowSource).
func (s *windowsEventSource) follow(ctx context.Context, changed func(), ended func(error)) (func(), error) {
	notifier, ok := s.log.(windowsEventNotifier)
	if !ok {
		return nil, errSourceFollowUnsupported
	}
	return notifier.subscribe(ctx, s.channel, changed, ended)
}

func (s *windowsEventSource) CurrentCursor(ctx context.Context) (string, error) {
	items, _, err := s.query(ctx, "", 1, true)
	if err != nil {
		return "", err
	}
	if len(items) == 0 {
		return "", nil
	}
	if len(items) != 1 || items[0].System.EventRecordID == 0 {
		return "", errors.New("Windows current position returned invalid event")
	}
	return items[0].cursor(), nil
}

// readWindow selects the window natively on System/TimeCreated/@SystemTime,
// widened to whole milliseconds, and keeps the entries exactly inside it.
func (s *windowsEventSource) readWindow(ctx context.Context, from, to time.Time, newestFirst bool, limit int) ([]SourceEntry, bool, error) {
	if err := validWindow(from, to, limit); err != nil {
		return nil, false, err
	}
	from, to = from.UTC(), to.UTC()
	low := from.Truncate(time.Millisecond)
	high := to.Truncate(time.Millisecond)
	if high.Before(to) {
		high = high.Add(time.Millisecond)
	}
	const layout = "2006-01-02T15:04:05.000Z"
	query := fmt.Sprintf("*[System[TimeCreated[@SystemTime>='%s' and @SystemTime<='%s']]]", low.Format(layout), high.Format(layout))
	// The few extra events cover entries the millisecond widening admits.
	// An event Go's XML reader refuses is skipped in a window: any user can
	// write one to the Application log.
	items, cut, err := s.queryEvents(ctx, query, limit+16, newestFirst, true)
	if err != nil {
		return nil, false, err
	}
	result := make([]SourceEntry, 0, min(len(items), limit))
	for _, item := range items {
		entry, err := item.sourceEntry()
		if err != nil {
			continue
		}
		at, _ := time.Parse(time.RFC3339Nano, entry.Record.Time)
		if at.Before(from) || at.After(to) {
			continue
		}
		result = append(result, windowEntry(entry))
		if len(result) == limit {
			break
		}
	}
	return result, cut, nil
}

var errWindowsEventCorrupt = errors.New("logging source: Windows event XML did not decode")

// windowEventBudget bounds the rendered XML one window read holds.
const windowEventBudget = 32 << 20

func (s *windowsEventSource) query(ctx context.Context, xpath string, count int, reverse bool) ([]windowsEvent, bool, error) {
	return s.queryEvents(ctx, xpath, count, reverse, false)
}

// queryEvents renders and decodes the events of xpath; skipCorrupt leaves
// out an event whose XML does not decode instead of failing the read.
func (s *windowsEventSource) queryEvents(ctx context.Context, xpath string, count int, reverse, skipCorrupt bool) ([]windowsEvent, bool, error) {
	budget := nativeCommandOutputLimit
	if count > 257 {
		budget = windowEventBudget
	}
	rendered, truncated, err := s.log.query(ctx, s.channel, xpath, count, reverse, budget)
	if err != nil {
		return nil, false, err
	}
	result := make([]windowsEvent, 0, len(rendered))
	for _, item := range rendered {
		var event windowsEvent
		if err := xml.Unmarshal([]byte(item.xml), &event); err != nil {
			if skipCorrupt {
				continue
			}
			return nil, false, fmt.Errorf("%w: %v", errWindowsEventCorrupt, err)
		}
		event.Message = item.message
		if item.message == "" && item.formatErr != nil {
			s.noteUnformatted(event.System.Provider.Name, item.formatErr)
		}
		result = append(result, event)
	}
	return result, truncated, nil
}

type windowsEvent struct {
	XMLName xml.Name `xml:"Event"`
	RawXML  string   `xml:",innerxml"`
	// Message is the event's formatted message, or empty when its
	// publisher's message resources are missing.
	Message string `xml:"-"`
	System  struct {
		Provider struct {
			Name string `xml:"Name,attr"`
		} `xml:"Provider"`
		EventID     uint64 `xml:"EventID"`
		Level       int64  `xml:"Level"`
		Task        uint64 `xml:"Task"`
		TimeCreated struct {
			SystemTime string `xml:"SystemTime,attr"`
		} `xml:"TimeCreated"`
		EventRecordID uint64 `xml:"EventRecordID"`
		Channel       string `xml:"Channel"`
		Execution     struct {
			ProcessID int64 `xml:"ProcessID,attr"`
		} `xml:"Execution"`
		Security struct {
			UserID string `xml:"UserID,attr"`
		} `xml:"Security"`
	} `xml:"System"`
	EventData struct {
		Data []struct {
			Name  string `xml:"Name,attr"`
			Value string `xml:",chardata"`
		} `xml:"Data"`
	} `xml:"EventData"`
}

func (e windowsEvent) cursorHash() string {
	value := []byte(e.RawXML)
	if len(value) == 0 {
		value, _ = xml.Marshal(e)
	}
	hash := sha256.Sum256(value)
	return hex.EncodeToString(hash[:])
}

func (e windowsEvent) cursor() string {
	return strconv.FormatUint(e.System.EventRecordID, 10) + ":" + e.cursorHash()
}

func (e windowsEvent) sourceEntry() (SourceEntry, error) {
	timestamp, err := time.Parse(time.RFC3339Nano, e.System.TimeCreated.SystemTime)
	if err != nil || e.System.EventRecordID == 0 {
		return SourceEntry{}, errors.New("invalid Windows event timestamp or record ID")
	}
	attrs := map[string]string{
		"CHANNEL":         e.System.Channel,
		"EVENT_ID":        strconv.FormatUint(e.System.EventID, 10),
		"EVENT_RECORD_ID": strconv.FormatUint(e.System.EventRecordID, 10),
		"TASK":            strconv.FormatUint(e.System.Task, 10),
	}
	parts := make([]string, 0, len(e.EventData.Data))
	for i, value := range e.EventData.Data {
		name := value.Name
		if name == "" {
			name = strconv.Itoa(i)
		}
		attrs["EVENT_DATA."+name] = value.Value
		parts = append(parts, value.Value)
	}
	message := e.Message
	if message == "" {
		message = fmt.Sprintf("Windows event %d", e.System.EventID)
		if len(parts) > 0 {
			message += ": " + strings.Join(parts, " ")
		}
	}
	return SourceEntry{
		Record:   wire.Record{Schema: 1, Time: timestamp.UTC().Format(time.RFC3339Nano), Level: e.System.Level, Msg: message, Attrs: attrs},
		Producer: &wire.ProducerClaim{Provider: e.System.Provider.Name, PID: e.System.Execution.ProcessID, User: e.System.Security.UserID},
	}, nil
}

func decodeWindowsEventCursor(value string) (uint64, string, error) {
	parts := strings.Split(value, ":")
	if len(parts) != 2 || len(parts[1]) != 64 {
		return 0, "", errors.New("invalid Windows event cursor")
	}
	id, err := strconv.ParseUint(parts[0], 10, 64)
	if err != nil || id == 0 {
		return 0, "", errors.New("invalid Windows event record ID")
	}
	if _, err := hex.DecodeString(parts[1]); err != nil {
		return 0, "", errors.New("invalid Windows event anchor hash")
	}
	return id, parts[1], nil
}
