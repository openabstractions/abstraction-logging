package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"

	"github.com/openabstractions/abstraction-facade/go-core/childproc"
)

const nativeCommandOutputLimit = 8 << 20

// errNativeOutputLimit: the native command wrote more than its bound. The
// runner stops the command and returns the retained prefix with this error.
var errNativeOutputLimit = errors.New("logging source: native command output exceeded limit")

// windowReader reads a source's entries whose time is within [from, to],
// newest first when newestFirst, at most limit (1..10000). Entries are
// normalized as Read normalizes them (withoutSensitiveFields applied). cut
// reports that the native reader's size bound ended the read before the
// window or the limit did: entries past those returned may be missing.
type windowReader interface {
	readWindow(ctx context.Context, from, to time.Time, newestFirst bool, limit int) (entries []SourceEntry, cut bool, err error)
}

const maxWindowEntries = 10000

func validWindow(from, to time.Time, limit int) error {
	if limit < 1 || limit > maxWindowEntries {
		return fmt.Errorf("logging source: window limit %d outside 1..%d", limit, maxWindowEntries)
	}
	if from.IsZero() || to.IsZero() || to.Before(from) {
		return errors.New("logging source: window needs from <= to")
	}
	return nil
}

// windowEntry applies Read's normalization to an entry a window returns.
func windowEntry(entry SourceEntry) SourceEntry {
	if entry.Record.Attrs != nil {
		entry.Record.Attrs = withoutSensitiveFields(entry.Record.Attrs)
	}
	return entry
}

// completeLines is output up to its last newline: a prefix the runner cut at
// its bound ends inside a line, which is dropped.
func completeLines(output []byte) []byte {
	if i := bytes.LastIndexByte(output, '\n'); i >= 0 {
		return output[:i+1]
	}
	return nil
}

type nativeCommandRunner interface {
	CommandPath(string) (string, error)
	Run(context.Context, string, ...string) ([]byte, error)
}

type execNativeCommandRunner struct{}

func (execNativeCommandRunner) CommandPath(name string) (string, error) {
	return nativeCommandPath(name)
}

func (execNativeCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return runNativeCommand(ctx, nativeCommandEnvironment(), name, args...)
}

// protectedCommandRunner is the elevated helper's runner (LOG-N1, FAC-H1):
// the same fixed command paths, and a fixed environment built from the
// system directory, never this process's own.
type protectedCommandRunner struct{}

func (protectedCommandRunner) CommandPath(name string) (string, error) {
	return nativeCommandPath(name)
}

func (protectedCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	env, err := protectedCommandEnvironment()
	if err != nil {
		return nil, err
	}
	return runNativeCommand(ctx, env, name, args...)
}

// runNativeCommand runs name with args and env, hidden, keeping at most
// nativeCommandOutputLimit bytes of output. A command that writes more is
// stopped; its retained prefix returns with errNativeOutputLimit.
func runNativeCommand(ctx context.Context, env []string, name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	command := childproc.Hidden(exec.CommandContext(ctx, name, args...))
	command.Env = env
	command.WaitDelay = 5 * time.Second
	stdout := &cappedOutput{limit: nativeCommandOutputLimit, onExceed: cancel}
	stderr := &cappedOutput{limit: 32 << 10}
	command.Stdout, command.Stderr = stdout, stderr
	err := command.Run()
	if stdout.exceeded {
		return stdout.Bytes(), errNativeOutputLimit
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(stderr.Bytes())))
	}
	return stdout.Bytes(), nil
}

// nativeCommandStarter starts a native command whose output streams while
// it runs. wait reaps the command after its output ended.
type nativeCommandStarter interface {
	Start(ctx context.Context, name string, args ...string) (output io.Reader, wait func() error, err error)
}

func (execNativeCommandRunner) Start(ctx context.Context, name string, args ...string) (io.Reader, func() error, error) {
	command := childproc.Hidden(exec.CommandContext(ctx, name, args...))
	command.Env = nativeCommandEnvironment()
	command.WaitDelay = 5 * time.Second
	stderr := &cappedOutput{limit: 32 << 10}
	command.Stderr = stderr
	stdout, err := command.StdoutPipe()
	if err != nil {
		return nil, nil, err
	}
	if err := command.Start(); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", name, err)
	}
	return stdout, func() error {
		if err := command.Wait(); err != nil {
			return fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(string(stderr.Bytes())))
		}
		return fmt.Errorf("%s exited", name)
	}, nil
}

// followNativeCommand runs a native command that writes as its source
// changes, such as journalctl --follow, and calls changed for every output
// it writes. ended reports the command stopping by itself. stop ends the
// command and returns after its last changed.
func followNativeCommand(runner nativeCommandRunner, path string, args []string, changed func(), ended func(error)) (func(), error) {
	starter, ok := runner.(nativeCommandStarter)
	if !ok {
		return nil, errSourceFollowUnsupported
	}
	life, cancel := context.WithCancel(context.Background())
	output, wait, err := starter.Start(life, path, args...)
	if err != nil {
		cancel()
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buffer := make([]byte, 32<<10)
		for {
			n, err := output.Read(buffer)
			if n > 0 {
				changed()
			}
			if err != nil {
				break
			}
		}
		err := wait()
		if life.Err() == nil {
			ended(err)
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}

func nativeCommandEnvironment() []string {
	env := os.Environ()
	fixed := env[:0]
	for _, value := range env {
		key, _, _ := strings.Cut(value, "=")
		if !strings.EqualFold(key, "LC_ALL") {
			fixed = append(fixed, value)
		}
	}
	return append(fixed, "LC_ALL=C")
}

// cappedOutput drains all output while retaining only a bounded prefix. It
// avoids leaving a child blocked on a full pipe after the memory limit, and
// calls onExceed once when the limit is first passed. Its buffer is a named
// field: an embedded bytes.Buffer would lend it ReadFrom, which io.Copy
// prefers to Write and which ignores the limit.
type cappedOutput struct {
	buffer   bytes.Buffer
	limit    int
	exceeded bool
	onExceed func()
}

func (b *cappedOutput) Bytes() []byte { return b.buffer.Bytes() }

func (b *cappedOutput) Write(p []byte) (int, error) {
	remaining := b.limit - b.buffer.Len()
	if remaining > 0 {
		if len(p) < remaining {
			_, _ = b.buffer.Write(p)
		} else {
			_, _ = b.buffer.Write(p[:remaining])
		}
	}
	if len(p) > remaining && !b.exceeded {
		b.exceeded = true
		if b.onExceed != nil {
			b.onExceed()
		}
	}
	return len(p), nil
}

type unavailableSource struct{ id string }

type nativeSourceEntry struct {
	entry  SourceEntry
	cursor string
}

func boundedNativePage(sourceID string, entries []nativeSourceEntry, cursor string, maxRecords, maxBytes int64) NativePage {
	count := len(entries)
	if int64(count) > maxRecords {
		count = int(maxRecords)
	}
	page := NativePage{Outcome: wire.PageOutcomePage, Entries: make([]SourceEntry, 0, count), Next: cursor, AtEnd: len(entries) <= int(maxRecords)}
	var used int64
	for _, candidate := range entries[:count] {
		record := sourceRecord(sourceID, candidate.entry)
		entry := SourceEntry{Record: record.Record, Producer: record.Producer}
		size := sourceRecordSize(&record)
		if used+size > maxBytes {
			if len(page.Entries) == 0 {
				return NativePage{Outcome: wire.PageOutcomeRecordTooLarge, Next: cursor}
			}
			page.AtEnd = false
			return page
		}
		used += size
		page.Entries = append(page.Entries, entry)
		page.Next = candidate.cursor
	}
	if len(entries) > count {
		page.AtEnd = false
	}
	return page
}

func (s unavailableSource) ID() string { return s.id }
func (s unavailableSource) Describe(context.Context) (wire.SourceDescriptor, error) {
	return wire.SourceDescriptor{ID: s.id, Availability: wire.SourceAvailabilityUnsupported, Limitations: []wire.SourceLimitation{wire.SourceLimitationVisibilityUnknown}}, nil
}
func (unavailableSource) Read(context.Context, string, int64, int64) (NativePage, error) {
	return NativePage{Outcome: wire.PageOutcomeUnsupported}, nil
}

func NativeSourceAdapters() []SourceAdapter {
	available := nativePlatformSourceAdapters(execNativeCommandRunner{})
	ids := []string{"windows/application", "windows/system", "windows/security", "linux/system-journal", "linux/user-journal", "macos/oslog"}
	result := make([]SourceAdapter, 0, len(ids))
	for _, id := range ids {
		if adapter := available[id]; adapter != nil {
			result = append(result, adapter)
		} else {
			result = append(result, unavailableSource{id: id})
		}
	}
	return result
}
