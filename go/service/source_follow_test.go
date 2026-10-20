package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// followFixture is a source whose entries the test appends and whose
// notification the test fires, as a platform would.
type followFixture struct {
	id             string
	mu             sync.Mutex
	entries        []SourceEntry
	reads          atomic.Int32
	arms           atomic.Int32
	stops          atomic.Int32
	changed        func()
	ended          func(error)
	armed          chan struct{}
	firstEmptyRead chan struct{}
}

func (f *followFixture) ID() string { return f.id }

func (f *followFixture) Describe(context.Context) (wire.SourceDescriptor, error) {
	return wire.SourceDescriptor{ID: f.id, Availability: wire.SourceAvailabilityAvailable}, nil
}

// Read returns the entries after cursor, a decimal count of entries read.
func (f *followFixture) Read(ctx context.Context, cursor string, maxRecords, _ int64) (NativePage, error) {
	readNumber := f.reads.Add(1)
	if err := ctx.Err(); err != nil {
		return NativePage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	after := 0
	if cursor != "" {
		if _, err := fmt.Sscanf(cursor, "n%d", &after); err != nil || after > len(f.entries) {
			return NativePage{Outcome: wire.PageOutcomeGap}, nil
		}
	}
	rest := f.entries[after:]
	if int64(len(rest)) > maxRecords {
		rest = rest[:maxRecords]
	}
	next := cursor
	if len(rest) > 0 {
		next = fmt.Sprintf("n%d", after+len(rest))
	}
	page := NativePage{Outcome: wire.PageOutcomePage, Entries: append([]SourceEntry(nil), rest...), Next: next, AtEnd: after+len(rest) == len(f.entries)}
	if f.firstEmptyRead != nil && readNumber == 1 && len(page.Entries) == 0 && page.AtEnd {
		// An append takes the same lock, so it follows this empty snapshot.
		f.firstEmptyRead <- struct{}{}
	}
	return page, nil
}

func (f *followFixture) CurrentCursor(context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fmt.Sprintf("n%d", len(f.entries)), nil
}

func (f *followFixture) follow(ctx context.Context, changed func(), ended func(error)) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.arms.Add(1)
	f.mu.Lock()
	f.changed, f.ended = changed, ended
	f.mu.Unlock()
	if f.armed != nil {
		f.armed <- struct{}{}
	}
	return func() { f.stops.Add(1) }, nil
}

// append adds an entry and fires the notification.
func (f *followFixture) append(msg string) {
	f.mu.Lock()
	f.entries = append(f.entries, SourceEntry{Record: wire.Record{Schema: 1, Time: "2026-11-27T10:11:12.000000Z", Msg: msg}})
	changed := f.changed
	f.mu.Unlock()
	changed()
}

// followHost serves adapters on a fresh endpoint and returns a client whose
// call budget is the test's remaining time.
func followHost(t *testing.T, name string, policy SourcePolicy, adapters ...SourceAdapter) *wire.SourceReaderClient {
	t.Helper()
	if runtime.GOOS == "darwin" {
		t.Skip("current Program proof limitation prevents the native IPC test")
	}
	endpoint := listen.Endpoint(fmt.Sprintf("ls-follow-%s-%d", name, os.Getpid()))
	host, err := Listen(endpoint, discardSink{})
	if err != nil {
		t.Fatal(err)
	}
	if err := host.EnableSourceReader(adapters, policy); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- host.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	budget := time.Minute
	if deadline, ok := t.Deadline(); ok {
		budget = time.Until(deadline)
	}
	return wire.NewSourceReaderClient(listen.FrameClient{Endpoint: endpoint, Timeout: budget, MaxFrame: 1 << 20})
}

func allowSources(context.Context, *identity.Peer, string, string) error { return nil }

type followReply struct {
	page wire.SourcePage
	err  error
}

func followAsync(client *wire.SourceReaderClient, cursor string, waitMs int64) <-chan followReply {
	result := make(chan followReply, 1)
	go func() {
		page, err := client.FollowSource(cursor, waitMs)
		result <- followReply{page, err}
	}()
	return result
}

// TestFollowSourceAnswersOnTheNotification: a follow arms the source's
// notification, waits, and answers the entry a change appends with one read
// before the wait and one after the wake. A second change is a second
// long-poll.
func TestFollowSourceAnswersOnTheNotification(t *testing.T) {
	fixture := &followFixture{
		id:             "windows/application",
		armed:          make(chan struct{}, 1),
		firstEmptyRead: make(chan struct{}, 1),
	}
	client := followHost(t, "wake", allowSources, fixture)
	start, err := client.StartAtEnd(fixture.id)
	if err != nil || start.Outcome != wire.HistoryPageOutcomePage {
		t.Fatalf("start at end %+v, %v", start, err)
	}
	cursor := start.Next
	for i, msg := range []string{"first change", "second change"} {
		fixture.reads.Store(0)
		result := followAsync(client, cursor, 30000)
		select {
		case <-fixture.armed:
		case <-t.Context().Done():
			t.Fatal("follow did not arm the notification")
		}
		select {
		case <-fixture.firstEmptyRead:
		case reply := <-result:
			t.Fatalf("follow returned before an empty first read: %+v, %v", reply.page, reply.err)
		case <-t.Context().Done():
			t.Fatal("follow did not finish its empty first read")
		}
		fixture.append(msg)
		var reply followReply
		select {
		case reply = <-result:
		case <-t.Context().Done():
			t.Fatal("follow did not answer the change")
		}
		page := reply.page
		if reply.err != nil || page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) != 1 || page.Records[0].Record.Msg != msg || !page.AtEnd || page.Next == cursor {
			t.Fatalf("follow %d: %+v, %v", i, page, reply.err)
		}
		if reads := fixture.reads.Load(); reads != 2 {
			t.Fatalf("follow %d read the source %d times, want one before the wait and one after the wake", i, reads)
		}
		cursor = page.Next
	}
	if arms, stops := fixture.arms.Load(), fixture.stops.Load(); arms != 2 || stops != 2 {
		t.Fatalf("notification armed %d and stopped %d times, want 2 and 2", arms, stops)
	}
}

// TestFollowSourceWaitEndReturnsTheSuppliedCursor: a wait that ends with no
// entries returns page, no records, at_end and the supplied cursor; entries
// already present answer without waiting.
func TestFollowSourceWaitEndReturnsTheSuppliedCursor(t *testing.T) {
	fixture := &followFixture{id: "windows/application"}
	client := followHost(t, "end", allowSources, fixture)
	start, err := client.StartAtEnd(fixture.id)
	if err != nil {
		t.Fatal(err)
	}
	page, err := client.FollowSource(start.Next, 20)
	if err != nil || page.Outcome != wire.HistoryPageOutcomePage || len(page.Records) != 0 || !page.AtEnd || page.Next != start.Next {
		t.Fatalf("ended wait %+v, %v", page, err)
	}
	fixture.mu.Lock()
	fixture.entries = append(fixture.entries, SourceEntry{Record: wire.Record{Schema: 1, Time: "2026-11-27T10:11:12.000000Z", Msg: "already there"}})
	fixture.mu.Unlock()
	fixture.reads.Store(0)
	page, err = client.FollowSource(start.Next, 30000)
	if err != nil || len(page.Records) != 1 || fixture.reads.Load() != 1 {
		t.Fatalf("present entry %+v, %v after %d reads", page, err, fixture.reads.Load())
	}
}

// TestFollowSourceRechecksTheRightAfterTheWake: a right withdrawn during the
// wait refuses the woken read with no records and the supplied cursor.
func TestFollowSourceRechecksTheRightAfterTheWake(t *testing.T) {
	fixture := &followFixture{id: "windows/application", armed: make(chan struct{}, 1)}
	var denied atomic.Bool
	client := followHost(t, "revoke", func(context.Context, *identity.Peer, string, string) error {
		if denied.Load() {
			return errors.New("revoked")
		}
		return nil
	}, fixture)
	start, err := client.StartAtEnd(fixture.id)
	if err != nil {
		t.Fatal(err)
	}
	result := followAsync(client, start.Next, 30000)
	select {
	case <-fixture.armed:
	case <-t.Context().Done():
		t.Fatal("follow did not arm the notification")
	}
	denied.Store(true)
	fixture.append("after the revocation")
	reply := <-result
	if reply.err != nil || reply.page.Outcome != wire.HistoryPageOutcomeNotPermitted || len(reply.page.Records) != 0 || reply.page.Next != start.Next || reply.page.AtEnd {
		t.Fatalf("revoked follow %+v, %v", reply.page, reply.err)
	}
	refused, err := client.FollowSource(start.Next, 30000)
	if err != nil || refused.Outcome != wire.HistoryPageOutcomeNotPermitted || fixture.arms.Load() != 1 {
		t.Fatalf("refused follow %+v, %v; armed %d times", refused, err, fixture.arms.Load())
	}
}

// TestFollowSourceEndedNotificationIsUnavailable: a notification that stops
// by itself ends the wait as unavailable; the next follow arms a new one.
func TestFollowSourceEndedNotificationIsUnavailable(t *testing.T) {
	fixture := &followFixture{id: "windows/application", armed: make(chan struct{}, 1)}
	client := followHost(t, "ended", allowSources, fixture)
	start, err := client.StartAtEnd(fixture.id)
	if err != nil {
		t.Fatal(err)
	}
	result := followAsync(client, start.Next, 30000)
	select {
	case <-fixture.armed:
	case <-t.Context().Done():
		t.Fatal("follow did not arm the notification")
	}
	fixture.mu.Lock()
	ended := fixture.ended
	fixture.mu.Unlock()
	ended(io.EOF)
	reply := <-result
	if reply.err != nil || reply.page.Outcome != wire.HistoryPageOutcomeUnavailable || reply.page.Next != start.Next {
		t.Fatalf("ended follow %+v, %v", reply.page, reply.err)
	}
	if _, err := client.FollowSource(start.Next, 0); err != nil || fixture.arms.Load() != 2 {
		t.Fatalf("follow after the end: %v; armed %d times", err, fixture.arms.Load())
	}
}

// TestFollowSourceRefusesWhatItCannotFollow: a source with no platform
// notification is unsupported once it has nothing to answer; a cursor this
// reader did not seal is gap; a wait past 30 s is invalid.
func TestFollowSourceRefusesWhatItCannotFollow(t *testing.T) {
	plain := &sourceFixture{id: "linux/system-journal"}
	following := &followFixture{id: "windows/application"}
	client := followHost(t, "refuse", allowSources, plain, following)
	start, err := client.StartAtEnd(plain.id)
	if err != nil {
		t.Fatal(err)
	}
	page, err := client.FollowSource(start.Next, 30000)
	if err != nil || page.Outcome != wire.HistoryPageOutcomeUnsupported || page.Next != start.Next || len(page.Records) != 0 {
		t.Fatalf("source without notification %+v, %v", page, err)
	}
	page, err = client.FollowSource("not-a-sealed-cursor", 0)
	if err != nil || page.Outcome != wire.HistoryPageOutcomeGap || page.Next != "not-a-sealed-cursor" {
		t.Fatalf("foreign cursor %+v, %v", page, err)
	}
	other, err := client.StartAtEnd(following.id)
	if err != nil {
		t.Fatal(err)
	}
	if page, err = client.FollowSource(other.Next, 30001); err == nil && page.Outcome != wire.HistoryPageOutcomeInvalid {
		t.Fatalf("a wait past 30 s answered %+v", page)
	}
}

// TestFollowNativeCommandWakesOnOutputAndReportsItsEnd: a following native
// command's output is a change; its exit by itself is the notification's end,
// and stop ends it without reporting one.
func TestFollowNativeCommandWakesOnOutputAndReportsItsEnd(t *testing.T) {
	starter := &pipeStarter{}
	changes := make(chan struct{}, 4)
	endedWith := make(chan error, 1)
	stop, err := followNativeCommand(starter, "journalctl", []string{"--follow"}, func() { changes <- struct{}{} }, func(err error) { endedWith <- err })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := starter.writer.Write([]byte("entry\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes:
	case <-t.Context().Done():
		t.Fatal("output did not wake")
	}
	starter.writer.Close()
	select {
	case err := <-endedWith:
		if err == nil {
			t.Fatal("end without a cause")
		}
	case <-t.Context().Done():
		t.Fatal("exit was not reported")
	}
	stop()

	stopped := &pipeStarter{}
	stop, err = followNativeCommand(stopped, "journalctl", nil, func() {}, func(err error) { endedWith <- err })
	if err != nil {
		t.Fatal(err)
	}
	stop()
	select {
	case err := <-endedWith:
		t.Fatalf("stop reported an end: %v", err)
	default:
	}
	if _, err := followNativeCommand(&fixtureCommandRunner{}, "journalctl", nil, func() {}, func(error) {}); !errors.Is(err, errSourceFollowUnsupported) {
		t.Fatalf("runner without streaming: %v", err)
	}
}

// fixtureCommandRunner runs nothing and cannot stream.
type fixtureCommandRunner struct{}

func (fixtureCommandRunner) CommandPath(name string) (string, error) { return name, nil }
func (fixtureCommandRunner) Run(context.Context, string, ...string) ([]byte, error) {
	return nil, errors.New("fixture runs nothing")
}

// pipeStarter streams what the test writes; cancelling the start context
// closes the stream, as killing a command does.
type pipeStarter struct {
	fixtureCommandRunner
	writer *io.PipeWriter
}

func (p *pipeStarter) Start(ctx context.Context, _ string, _ ...string) (io.Reader, func() error, error) {
	reader, writer := io.Pipe()
	p.writer = writer
	context.AfterFunc(ctx, func() { writer.Close() })
	return reader, func() error { return errors.New("fixture command exited") }, nil
}
