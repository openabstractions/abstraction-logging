//go:build windows

package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	"golang.org/x/sys/windows"
)

// countedEventSource is the Application adapter, counting its reads and
// telling the test when its subscription is armed and when a read returned.
type countedEventSource struct {
	*windowsEventSource
	reads atomic.Int32
	armed chan struct{}
	read  chan struct{}
}

func (s *countedEventSource) Read(ctx context.Context, cursor string, maxRecords, maxBytes int64) (NativePage, error) {
	s.reads.Add(1)
	defer func() {
		select {
		case s.read <- struct{}{}:
		default:
		}
	}()
	return s.windowsEventSource.Read(ctx, cursor, maxRecords, maxBytes)
}

func (s *countedEventSource) follow(ctx context.Context, changed func(), ended func(error)) (func(), error) {
	stop, err := s.windowsEventSource.follow(ctx, changed, ended)
	if err == nil {
		s.armed <- struct{}{}
	}
	return stop, err
}

// TestWindowsFollowSourceWakesOnAWrittenEvent follows the Application log
// through an Event Log subscription: an event written after the follow's
// first read is answered on the subscription's signal, with one read before
// the wait and one after the wake.
func TestWindowsFollowSourceWakesOnAWrittenEvent(t *testing.T) {
	nonce := make([]byte, 6)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	name := "OATestLogFollow" + hex.EncodeToString(nonce)
	source := &countedEventSource{windowsEventSource: nativePlatformSourceAdapters(nil)["windows/application"].(*windowsEventSource), armed: make(chan struct{}, 1), read: make(chan struct{}, 1)}
	client := followHost(t, "windows", allowSources, source)
	start, err := client.StartAtEnd(source.ID())
	if err != nil || start.Outcome != wire.HistoryPageOutcomePage {
		t.Fatalf("start at end %+v, %v", start, err)
	}
	cursor := start.Next
	written := false
	var writtenAt time.Time
	// Other programs write to the Application log too; each of their events
	// is a change and answers one follow.
	for {
		source.reads.Store(0)
		select {
		case <-source.read:
		default:
		}
		result := followAsync(client, cursor, 30000)
		if !written {
			select {
			case <-source.armed:
			case <-t.Context().Done():
				t.Fatal("follow did not subscribe")
			}
			select {
			case <-source.read:
			case <-t.Context().Done():
				t.Fatal("follow did not read")
			}
			reportTestEvents(t, name, name+" followed")
			written, writtenAt = true, time.Now()
		} else {
			<-source.armed
		}
		var reply followReply
		select {
		case reply = <-result:
		case <-t.Context().Done():
			t.Fatal("follow did not answer the written event")
		}
		page := reply.page
		if reply.err != nil || page.Outcome != wire.HistoryPageOutcomePage {
			t.Fatalf("follow %+v, %v", page, reply.err)
		}
		if len(page.Records) == 0 {
			t.Fatalf("a follow ended without a change: %+v", page)
		}
		if reads := source.reads.Load(); reads > 2 {
			t.Fatalf("one follow read the source %d times", reads)
		}
		// The wait's own end also reads once more; an answer before it came
		// from the subscription's signal.
		if waited := time.Since(writtenAt); waited >= 29*time.Second {
			t.Fatalf("the follow answered after %v, at its wait's end", waited)
		}
		cursor = page.Next
		for _, record := range page.Records {
			if record.Producer != nil && record.Producer.Provider == name {
				return
			}
		}
	}
}

// TestWindowsSecuritySubscriptionDenialIsPermissionDenied: an unelevated
// subscription to the Security channel reports ErrSourcePermissionDenied,
// which FollowSource answers forbidden.
func TestWindowsSecuritySubscriptionDenialIsPermissionDenied(t *testing.T) {
	if windows.GetCurrentProcessToken().IsElevated() {
		t.Skip("elevated: the Security channel is readable")
	}
	stop, err := wevtapiEventLog{}.subscribe(t.Context(), "Security", func() {}, func(error) {})
	if err == nil {
		stop()
	}
	if !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("subscribe: %v", err)
	}
}
