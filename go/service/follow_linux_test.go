//go:build linux

package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"
)

// streamingRunner records the arguments of a started command.
type streamingRunner struct {
	pipeStarter
	args []string
}

func (r *streamingRunner) Start(ctx context.Context, name string, args ...string) (io.Reader, func() error, error) {
	r.args = append([]string{name}, args...)
	return r.pipeStarter.Start(ctx, name, args...)
}

// TestJournalFollowRunsTheJournalsOwnWait: the system journal follows with
// journalctl --follow from its newest entry.
func TestJournalFollowRunsTheJournalsOwnWait(t *testing.T) {
	runner := &streamingRunner{}
	source := &journalSource{id: "linux/system-journal", runner: runner, path: "/usr/bin/journalctl"}
	source.pathOnce.Do(func() {})
	stop, err := source.follow(t.Context(), func() {}, func(error) {})
	if err != nil {
		t.Fatal(err)
	}
	stop()
	want := []string{"/usr/bin/journalctl", "--no-pager", "--quiet", "--output=cat", "--system", "--follow", "--lines=1"}
	if !slices.Equal(runner.args, want) {
		t.Fatalf("follow ran %q, want %q", runner.args, want)
	}
}

// TestJournalFollowWakesOnALoggedEntry follows this user's journal, which
// its user can always read, with journalctl and writes one entry through
// logger(1): the follow wakes, and a read from the cursor taken before it
// finds the entry.
func TestJournalFollowWakesOnALoggedEntry(t *testing.T) {
	source := nativePlatformSourceAdapters(execNativeCommandRunner{})["linux/user-journal"].(*journalSource)
	if _, err := source.Describe(t.Context()); err != nil {
		t.Skipf("journalctl unavailable: %v", err)
	}
	if _, err := os.Stat("/usr/bin/logger"); err != nil {
		t.Skip("logger unavailable")
	}
	baseline, err := source.CurrentCursor(t.Context())
	if errors.Is(err, ErrSourcePermissionDenied) {
		t.Skipf("user journal not readable: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	changes := make(chan struct{}, 1024)
	stop, err := source.follow(t.Context(), func() {
		select {
		case changes <- struct{}{}:
		default:
		}
	}, func(err error) { t.Errorf("journalctl --follow ended: %v", err) })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	// The first output is the newest entry, written once journalctl watches.
	select {
	case <-changes:
	case <-t.Context().Done():
		t.Skip("journalctl wrote no newest entry; the journal may be empty")
	}
	tag := fmt.Sprintf("oatestlogfollow%d", time.Now().UnixNano())
	if out, err := exec.Command("/usr/bin/logger", "-t", tag, "followed entry "+tag).CombinedOutput(); err != nil {
		t.Skipf("logger: %v %s", err, out)
	}
	cursor := baseline
	for {
		select {
		case <-changes:
		case <-t.Context().Done():
			t.Fatal("journalctl --follow did not wake on the logged entry")
		}
		for {
			page, err := source.Read(t.Context(), cursor, 256, 65536)
			if err != nil || page.Outcome.String() != "page" {
				t.Fatalf("read %+v, %v", page, err)
			}
			for _, entry := range page.Entries {
				if entry.Record.Attrs["SYSLOG_IDENTIFIER"] == tag {
					return
				}
			}
			cursor = page.Next
			if page.AtEnd {
				break
			}
		}
	}
}
