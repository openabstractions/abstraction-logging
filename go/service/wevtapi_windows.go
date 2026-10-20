//go:build windows

package service

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// In-house bindings to the Windows Event Log API (wevtapi.dll, loaded from
// the system directory). The Event Log is read through these calls only.
var (
	wevtapi       = windows.NewLazySystemDLL("wevtapi.dll")
	procEvtQuery  = wevtapi.NewProc("EvtQuery")
	procEvtNext   = wevtapi.NewProc("EvtNext")
	procEvtRender = wevtapi.NewProc("EvtRender")
	procEvtClose  = wevtapi.NewProc("EvtClose")

	procEvtOpenPublisherMetadata = wevtapi.NewProc("EvtOpenPublisherMetadata")
	procEvtFormatMessage         = wevtapi.NewProc("EvtFormatMessage")
)

const (
	evtQueryChannelPath      = 0x1
	evtQueryReverseDirection = 0x200
	evtRenderEventXML        = 1
	evtFormatMessageEvent    = 1

	errorAccessDenied       = syscall.Errno(5)
	errorInsufficientBuffer = syscall.Errno(122)
	errorNoMoreItems        = syscall.Errno(259)
	errorTimeout            = syscall.Errno(1460)

	// A message whose inserts EvtFormatMessage could not all resolve still
	// comes back formatted, as Event Viewer shows it.
	errorEvtUnresolvedValueInsert     = syscall.Errno(15029)
	errorEvtUnresolvedParameterInsert = syscall.Errno(15030)
	errorEvtMaxInsertsReached         = syscall.Errno(15031)

	// evtNextBatch handles are taken per EvtNext; evtNextWait bounds one
	// wait so a cancelled caller is noticed.
	evtNextBatch       = 64
	evtNextWaitMillis  = 500
	evtRenderFirstSize = 4096
)

type evtHandle uintptr

// renderedEvent is one event as the Event Log API gives it: its XML and the
// message its publisher's resources format, as Event Viewer shows it.
// message is empty when the event's publisher has no usable message
// resources; formatErr then says why, unless the event names no publisher.
type renderedEvent struct {
	xml       string
	message   string
	formatErr error
}

// windowsEventLog queries one fixed channel and returns each matching event
// rendered. It renders at most count events and at most budget UTF-8 bytes
// of XML and message; truncated reports that the budget stopped it.
type windowsEventLog interface {
	available() error
	query(ctx context.Context, channel, xpath string, count int, reverse bool, budget int) (events []renderedEvent, truncated bool, err error)
}

type wevtapiEventLog struct{}

func (wevtapiEventLog) available() error {
	for _, proc := range []*windows.LazyProc{procEvtQuery, procEvtNext, procEvtRender, procEvtClose} {
		if err := proc.Find(); err != nil {
			return fmt.Errorf("Windows Event Log API unavailable: %w", err)
		}
	}
	return nil
}

func (l wevtapiEventLog) query(ctx context.Context, channel, xpath string, count int, reverse bool, budget int) ([]renderedEvent, bool, error) {
	if err := l.available(); err != nil {
		return nil, false, err
	}
	if xpath == "" {
		xpath = "*"
	}
	results, err := evtQuery(channel, xpath, reverse)
	if err != nil {
		return nil, false, err
	}
	defer evtClose(results)
	publishers := publisherMetadata{}
	defer publishers.close()
	events := []renderedEvent{}
	used := 0
	buffer := make([]uint16, evtRenderFirstSize)
	handles := make([]evtHandle, evtNextBatch)
	for len(events) < count {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		want := min(count-len(events), evtNextBatch)
		n, done, err := evtNext(ctx, results, handles[:want])
		if err != nil {
			return nil, false, err
		}
		if done {
			break
		}
		var stop bool
		for i, handle := range handles[:n] {
			if stop {
				evtClose(handle)
				continue
			}
			var rendered renderedEvent
			rendered.xml, buffer, err = evtRenderXML(handle, buffer, budget-used)
			if err == nil {
				rendered.message, buffer, rendered.formatErr, err = publishers.format(handle, rendered.xml, buffer, budget-used-len(rendered.xml))
			}
			evtClose(handle)
			handles[i] = 0
			if errors.Is(err, errNativeOutputLimit) {
				stop = true
				continue
			}
			if err != nil {
				for _, rest := range handles[i+1 : n] {
					evtClose(rest)
				}
				return nil, false, err
			}
			used += len(rendered.xml) + len(rendered.message)
			events = append(events, rendered)
		}
		if stop {
			return events, true, nil
		}
	}
	return events, false, nil
}

func evtQuery(channel, xpath string, reverse bool) (evtHandle, error) {
	path, err := windows.UTF16PtrFromString(channel)
	if err != nil {
		return 0, err
	}
	query, err := windows.UTF16PtrFromString(xpath)
	if err != nil {
		return 0, err
	}
	flags := uintptr(evtQueryChannelPath)
	if reverse {
		flags |= evtQueryReverseDirection
	}
	handle, _, callErr := procEvtQuery.Call(0, uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(query)), flags)
	if handle == 0 {
		return 0, wevtapiError("EvtQuery", callErr)
	}
	return evtHandle(handle), nil
}

// evtNext fills handles with the next events. done reports the end of the
// result set (ERROR_NO_MORE_ITEMS).
func evtNext(ctx context.Context, results evtHandle, handles []evtHandle) (int, bool, error) {
	for {
		var returned uint32
		ok, _, callErr := procEvtNext.Call(uintptr(results), uintptr(len(handles)), uintptr(unsafe.Pointer(&handles[0])), evtNextWaitMillis, 0, uintptr(unsafe.Pointer(&returned)))
		if ok != 0 {
			if int(returned) > len(handles) {
				return 0, false, errors.New("EvtNext returned more events than requested")
			}
			return int(returned), returned == 0, nil
		}
		switch {
		case errors.Is(callErr, errorNoMoreItems):
			return 0, true, nil
		case errors.Is(callErr, errorTimeout):
			// A cancelled caller is noticed between waits.
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
			continue
		}
		return 0, false, wevtapiError("EvtNext", callErr)
	}
}

// evtRenderXML renders one event as XML into buffer, growing it as the
// event needs and refusing an event larger than budget UTF-16 bytes.
func evtRenderXML(event evtHandle, buffer []uint16, budget int) (string, []uint16, error) {
	for {
		var used, properties uint32
		ok, _, callErr := procEvtRender.Call(0, uintptr(event), evtRenderEventXML, uintptr(len(buffer)*2), uintptr(unsafe.Pointer(&buffer[0])), uintptr(unsafe.Pointer(&used)), uintptr(unsafe.Pointer(&properties)))
		if ok != 0 {
			if int(used) > len(buffer)*2 {
				return "", buffer, errors.New("EvtRender reported more bytes than its buffer")
			}
			text := windows.UTF16ToString(buffer[:used/2])
			if len(text) > budget {
				return "", buffer, errNativeOutputLimit
			}
			return text, buffer, nil
		}
		if !errors.Is(callErr, errorInsufficientBuffer) {
			return "", buffer, wevtapiError("EvtRender", callErr)
		}
		if int(used) > 2*budget+2 || used == 0 {
			return "", buffer, errNativeOutputLimit
		}
		buffer = make([]uint16, (used+1)/2)
	}
}

// publisherMetadata holds the publisher metadata one query opened, by
// publisher name, so each publisher's message resources load once.
type publisherMetadata map[string]publisherHandle

type publisherHandle struct {
	handle evtHandle
	err    error
}

func (p publisherMetadata) close() {
	for _, opened := range p {
		evtClose(opened.handle)
	}
}

// format is the event's message as its publisher's resources format it
// (EvtFormatMessage with EvtFormatMessageEvent). A publisher without usable
// message resources leaves message empty and returns the reason in
// formatErr. err is errNativeOutputLimit for a message past budget bytes.
func (p publisherMetadata) format(event evtHandle, rendered string, buffer []uint16, budget int) (message string, out []uint16, formatErr, err error) {
	name := eventPublisher(rendered)
	if name == "" {
		return "", buffer, nil, nil
	}
	opened, seen := p[name]
	if !seen {
		opened.handle, opened.err = evtOpenPublisherMetadata(name)
		p[name] = opened
	}
	if opened.err != nil {
		return "", buffer, opened.err, nil
	}
	message, buffer, formatErr = evtFormatMessage(opened.handle, event, buffer)
	if formatErr != nil {
		return "", buffer, formatErr, nil
	}
	if len(message) > budget {
		return "", buffer, nil, errNativeOutputLimit
	}
	return message, buffer, nil, nil
}

// eventPublisher is the Name of the rendered event's System/Provider.
func eventPublisher(rendered string) string {
	decoder := xml.NewDecoder(strings.NewReader(rendered))
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name.Local != "Provider" {
			continue
		}
		for _, attr := range start.Attr {
			if attr.Name.Local == "Name" {
				return attr.Value
			}
		}
		return ""
	}
}

func evtOpenPublisherMetadata(name string) (evtHandle, error) {
	if err := procEvtOpenPublisherMetadata.Find(); err != nil {
		return 0, err
	}
	publisher, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return 0, err
	}
	handle, _, callErr := procEvtOpenPublisherMetadata.Call(0, uintptr(unsafe.Pointer(publisher)), 0, 0, 0)
	if handle == 0 {
		return 0, wevtapiError("EvtOpenPublisherMetadata", callErr)
	}
	return evtHandle(handle), nil
}

// evtFormatMessageMax bounds one formatted message, in UTF-16 units.
const evtFormatMessageMax = 1 << 20

// evtFormatMessage formats the event's message into buffer, growing it as
// the message needs. Line ends become \n and trailing space is dropped.
func evtFormatMessage(publisher, event evtHandle, buffer []uint16) (string, []uint16, error) {
	if err := procEvtFormatMessage.Find(); err != nil {
		return "", buffer, err
	}
	for {
		var used uint32
		ok, _, callErr := procEvtFormatMessage.Call(uintptr(publisher), uintptr(event), 0, 0, 0, evtFormatMessageEvent, uintptr(len(buffer)), uintptr(unsafe.Pointer(&buffer[0])), uintptr(unsafe.Pointer(&used)))
		if ok == 0 && errors.Is(callErr, errorInsufficientBuffer) {
			if used == 0 || used > evtFormatMessageMax {
				return "", buffer, errors.New("EvtFormatMessage: message too large")
			}
			buffer = make([]uint16, used)
			continue
		}
		partial := errors.Is(callErr, errorEvtUnresolvedValueInsert) || errors.Is(callErr, errorEvtUnresolvedParameterInsert) || errors.Is(callErr, errorEvtMaxInsertsReached)
		if ok == 0 && (!partial || used == 0) {
			return "", buffer, wevtapiError("EvtFormatMessage", callErr)
		}
		if int(used) > len(buffer) {
			return "", buffer, errors.New("EvtFormatMessage reported more characters than its buffer")
		}
		text := strings.ReplaceAll(windows.UTF16ToString(buffer[:used]), "\r\n", "\n")
		text = strings.TrimRight(text, " \t\r\n")
		if text == "" {
			return "", buffer, errors.New("EvtFormatMessage: empty message")
		}
		return text, buffer, nil
	}
}

func evtClose(handle evtHandle) {
	if handle != 0 {
		_, _, _ = procEvtClose.Call(uintptr(handle))
	}
}

// wevtapiError keeps the Windows error code; an access denial wraps
// ErrSourcePermissionDenied.
func wevtapiError(call string, err error) error {
	var code syscall.Errno
	if !errors.As(err, &code) || code == 0 {
		return fmt.Errorf("%s failed", call)
	}
	if code == errorAccessDenied {
		return fmt.Errorf("%w: %s: %v", ErrSourcePermissionDenied, call, code)
	}
	return fmt.Errorf("%s: %w", call, code)
}

var procEvtSubscribe = wevtapi.NewProc("EvtSubscribe")

const evtSubscribeToFutureEvents = 1

// subscribe arms an Event Log subscription to the channel's future events
// whose signal event the service sets when events arrive. Each signal is
// reset, the subscription's events are drained and closed unread, and
// changed is called. stop ends the subscription after its last changed.
func (wevtapiEventLog) subscribe(ctx context.Context, channel string, changed func(), ended func(error)) (func(), error) {
	if err := procEvtSubscribe.Find(); err != nil {
		return nil, errSourceFollowUnsupported
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := windows.UTF16PtrFromString(channel)
	if err != nil {
		return nil, err
	}
	query, err := windows.UTF16PtrFromString("*")
	if err != nil {
		return nil, err
	}
	signal, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		return nil, fmt.Errorf("CreateEvent: %w", err)
	}
	quit, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		windows.CloseHandle(signal)
		return nil, fmt.Errorf("CreateEvent: %w", err)
	}
	handle, _, callErr := procEvtSubscribe.Call(0, uintptr(signal), uintptr(unsafe.Pointer(path)), uintptr(unsafe.Pointer(query)), 0, 0, 0, evtSubscribeToFutureEvents)
	if handle == 0 {
		windows.CloseHandle(quit)
		windows.CloseHandle(signal)
		return nil, wevtapiError("EvtSubscribe", callErr)
	}
	subscription := evtHandle(handle)
	handles := make([]evtHandle, evtNextBatch)
	// The service signals a pull subscription once EvtNext has reported no
	// more items; the first drain arms it.
	if err := drainSubscription(subscription, handles); err != nil {
		evtClose(subscription)
		windows.CloseHandle(quit)
		windows.CloseHandle(signal)
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			event, err := windows.WaitForMultipleObjects([]windows.Handle{quit, signal}, false, windows.INFINITE)
			if err != nil {
				ended(fmt.Errorf("Event Log subscription wait: %w", err))
				return
			}
			if event != windows.WAIT_OBJECT_0+1 {
				return
			}
			// Reset before draining: events arriving during the drain set
			// the signal again.
			if err := windows.ResetEvent(signal); err != nil {
				ended(fmt.Errorf("Event Log subscription reset: %w", err))
				return
			}
			if err := drainSubscription(subscription, handles); err != nil {
				ended(err)
				return
			}
			changed()
		}
	}()
	return func() {
		_ = windows.SetEvent(quit)
		<-done
		evtClose(subscription)
		windows.CloseHandle(quit)
		windows.CloseHandle(signal)
	}, nil
}

// drainSubscription takes every event the subscription holds and closes it
// unread; the reader reads the channel itself.
func drainSubscription(subscription evtHandle, handles []evtHandle) error {
	for {
		var returned uint32
		ok, _, callErr := procEvtNext.Call(uintptr(subscription), uintptr(len(handles)), uintptr(unsafe.Pointer(&handles[0])), 0, 0, uintptr(unsafe.Pointer(&returned)))
		if ok == 0 {
			if errors.Is(callErr, errorNoMoreItems) || errors.Is(callErr, errorTimeout) {
				return nil
			}
			return wevtapiError("EvtNext", callErr)
		}
		if int(returned) > len(handles) {
			return errors.New("EvtNext returned more events than requested")
		}
		for i := range handles[:returned] {
			evtClose(handles[i])
			handles[i] = 0
		}
		if returned == 0 {
			return nil
		}
	}
}
