//go:build linux

package service

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

type fixtureNativeRunner struct {
	path    string
	outputs map[string][]byte
	err     map[string]error
	args    [][]string
}

func (r *fixtureNativeRunner) CommandPath(string) (string, error) {
	if r.path == "" {
		return "", fmt.Errorf("not found")
	}
	return r.path, nil
}

func TestLinuxNativeCommandIgnoresPathDecoy(t *testing.T) {
	decoyDir := t.TempDir()
	decoy := decoyDir + "/journalctl"
	if err := os.WriteFile(decoy, []byte("decoy"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", decoyDir)
	got, err := nativeCommandPath("journalctl")
	if err == nil && got == decoy {
		t.Fatalf("native command selected PATH decoy %q", got)
	}
	if err != nil && got != "" {
		t.Fatalf("unsupported command path %q with error %v", got, err)
	}
}

func TestNativeCommandPinsEnglishLocaleForStableDiagnostics(t *testing.T) {
	env := nativeCommandEnvironment()
	count := 0
	for _, value := range env {
		if strings.HasPrefix(value, "LC_ALL=") {
			count++
			if value != "LC_ALL=C" {
				t.Fatalf("locale override = %q", value)
			}
		}
	}
	if count != 1 {
		t.Fatalf("locale override count = %d", count)
	}
}
func (r *fixtureNativeRunner) Run(_ context.Context, _ string, args ...string) ([]byte, error) {
	r.args = append(r.args, append([]string(nil), args...))
	key := strings.Join(args, " ")
	return r.outputs[key], r.err[key]
}

func journalFixture(cursor string, micros int64, message string) string {
	value := map[string]string{"__CURSOR": cursor, "__REALTIME_TIMESTAMP": fmt.Sprint(micros), "PRIORITY": "4", "MESSAGE": message, "_TRANSPORT": "fixture", "_PID": "23"}
	data, _ := json.Marshal(value)
	return string(data)
}

func TestJournalSourceReadsOldestBoundedPagesAndChecksAnchor(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}}
	source := &journalSource{id: "linux/system-journal", runner: runner}
	if descriptor, err := source.Describe(context.Background()); err != nil || descriptor.Availability.String() != "available" {
		t.Fatalf("descriptor %+v, %v", descriptor, err)
	}
	firstArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--system", "--lines=+3", "--show-cursor"}
	runner.outputs[strings.Join(firstArgs, " ")] = []byte(journalFixture("c1", 1_000_000, "one") + "\n" + journalFixture("c2", 2_000_000, "two") + "\n" + journalFixture("c3", 3_000_000, "three") + "\n-- cursor: c3\n")
	page, err := source.Read(context.Background(), "", 2, 65536)
	if err != nil || page.Outcome.String() != "page" || len(page.Entries) != 2 || page.Entries[0].Record.Msg != "one" || page.Entries[1].Record.Msg != "two" || page.Next != "c2" || page.AtEnd {
		t.Fatalf("first bounded page %+v, %v", page, err)
	}
	anchorArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--system", "--cursor=c2", "--lines=+1"}
	nextArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--system", "--after-cursor=c2", "--lines=+3", "--show-cursor"}
	runner.outputs[strings.Join(anchorArgs, " ")] = []byte(journalFixture("c2", 2_000_000, "two") + "\n")
	runner.outputs[strings.Join(nextArgs, " ")] = []byte(journalFixture("c3", 3_000_000, "three") + "\n-- cursor: c3\n")
	page, err = source.Read(context.Background(), "c2", 2, 65536)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Record.Msg != "three" || !page.AtEnd {
		t.Fatalf("continued page %+v, %v", page, err)
	}
	if !strings.Contains(strings.Join(runner.args[len(runner.args)-1], " "), "--lines=+3") {
		t.Fatalf("did not request oldest bounded events: %v", runner.args[len(runner.args)-1])
	}
}

func TestJournalSourceReportsGapWhenAnchorWasLost(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}}
	source := &journalSource{id: "linux/user-journal", user: true, runner: runner, path: "/usr/bin/journalctl"}
	anchorArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--user", "--cursor=old", "--lines=+1"}
	runner.outputs[strings.Join(anchorArgs, " ")] = []byte(journalFixture("new", 2_000_000, "new") + "\n")
	page, err := source.Read(context.Background(), "old", 10, 65536)
	if err != nil || page.Outcome.String() != "gap" || len(page.Entries) != 0 || len(runner.args) != 1 {
		t.Fatalf("lost anchor %+v, %v; calls=%v", page, err, runner.args)
	}
	if !strings.Contains(strings.Join(runner.args[0], " "), "--user") {
		t.Fatalf("user source used wrong journal scope: %v", runner.args[0])
	}
}

func TestJournalCurrentCursorUsesBoundedLatestEntryOrEmptyBaseline(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}}
	source := &journalSource{id: "linux/system-journal", runner: runner, path: runner.path}
	args := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--system", "--lines=1", "--reverse", "--show-cursor"}
	runner.outputs[strings.Join(args, " ")] = []byte(journalFixture("latest", 2_000_000, "latest") + "\n-- cursor: latest\n")
	cursor, err := source.CurrentCursor(context.Background())
	if err != nil || cursor != "latest" {
		t.Fatalf("latest baseline cursor %q, %v", cursor, err)
	}
	if got := strings.Join(runner.args[0], " "); got != strings.Join(args, " ") {
		t.Fatalf("unbounded or non-tail native query: %s", got)
	}
	runner.outputs[strings.Join(args, " ")] = nil
	cursor, err = source.CurrentCursor(context.Background())
	if err != nil || cursor != "" {
		t.Fatalf("empty baseline cursor %q, %v", cursor, err)
	}
}

func TestJournalSourceReportsGapWhenNativeCursorSeekFails(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}, err: map[string]error{}}
	source := &journalSource{id: "linux/user-journal", user: true, runner: runner, path: "/usr/bin/journalctl"}
	anchorArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--user", "--cursor=old", "--lines=+1"}
	runner.err[strings.Join(anchorArgs, " ")] = fmt.Errorf("journalctl: exit status 1: Failed to seek to cursor: No such file or directory")
	page, err := source.Read(context.Background(), "old", 10, 65536)
	if err != nil || page.Outcome.String() != "gap" || len(page.Entries) != 0 {
		t.Fatalf("missing native cursor %+v, %v", page, err)
	}
}

func TestJournalSourceKeepsPermissionFailureDistinctFromMissingCursor(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}, err: map[string]error{}}
	source := &journalSource{id: "linux/user-journal", user: true, runner: runner, path: "/usr/bin/journalctl"}
	anchorArgs := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--user", "--cursor=old", "--lines=+1"}
	runner.err[strings.Join(anchorArgs, " ")] = fmt.Errorf("journalctl: exit status 1: Failed to seek to cursor: Permission denied")
	_, err := source.Read(context.Background(), "old", 10, 65536)
	if !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("permission failure = %v, want ErrSourcePermissionDenied", err)
	}
}

func TestJournalReadWindowAsksForUTCBoundsAndDirection(t *testing.T) {
	runner := &fixtureNativeRunner{path: "/usr/bin/journalctl", outputs: map[string][]byte{}, err: map[string]error{}}
	source := &journalSource{id: "linux/system-journal", runner: runner, path: runner.path}
	from := time.Date(2026, 11, 23, 10, 0, 0, 1500, time.UTC)
	to := time.Date(2026, 11, 23, 11, 0, 0, 0, time.FixedZone("x", 3600))
	newest := []string{"--no-pager", "--quiet", "--output=json", "--utc", "--system", "--since=2026-11-23 10:00:00.000001 UTC", "--until=2026-11-23 10:00:00.000000 UTC", "--reverse", "--lines=2"}
	if _, _, err := source.readWindow(context.Background(), from, to, true, 2); err == nil {
		t.Fatal("accepted a window that ends before it starts")
	}
	to = time.Date(2026, 11, 23, 12, 0, 0, 0, time.FixedZone("x", 3600))
	newest[6] = "--until=2026-11-23 11:00:00.000000 UTC"
	runner.outputs[strings.Join(newest, " ")] = []byte(journalFixture("c3", time.Date(2026, 11, 23, 10, 59, 0, 0, time.UTC).UnixMicro(), "three") + "\n" +
		journalFixture("c2", time.Date(2026, 11, 23, 10, 30, 0, 0, time.UTC).UnixMicro(), "two") + "\n")
	entries, _, err := source.readWindow(context.Background(), from, to, true, 2)
	if err != nil || len(entries) != 2 || entries[0].Record.Msg != "three" || entries[1].Record.Msg != "two" {
		t.Fatalf("newest first %+v, %v (calls %v)", entries, err, runner.args)
	}
	oldest := append(append([]string(nil), newest[:7]...), "--lines=+5")
	runner.outputs[strings.Join(oldest, " ")] = []byte(journalFixture("c0", time.Date(2026, 11, 23, 10, 0, 0, 1000, time.UTC).UnixMicro(), "before") + "\n" +
		journalFixture("c2", time.Date(2026, 11, 23, 10, 30, 0, 0, time.UTC).UnixMicro(), "two") + "\n" + `{"__CURSOR":"c3","__REAL`)
	runner.err[strings.Join(oldest, " ")] = errNativeOutputLimit
	entries, _, err = source.readWindow(context.Background(), from, to, false, 5)
	if err != nil || len(entries) != 1 || entries[0].Record.Msg != "two" {
		t.Fatalf("oldest first from a cut page %+v, %v (calls %v)", entries, err, runner.args)
	}
	runner.err[strings.Join(oldest, " ")] = fmt.Errorf("journalctl: exit status 1: Permission denied")
	if _, _, err := source.readWindow(context.Background(), from, to, false, 5); !errors.Is(err, ErrSourcePermissionDenied) {
		t.Fatalf("denial %v", err)
	}
}

// TestJournalReadWindowFindsALoggedEntry writes one entry through logger(1)
// and reads it back by window, in both directions, from the journal source
// that holds it. journald files an entry from a regular user (uid 1000 and
// up) in that user's own journal when the journal is persistent and
// SplitMode=uid, the default; otherwise it goes to the system journal. The
// hosted Ubuntu runner logs as uid 1001 with a persistent journal, so there
// the entry is in the user journal and the system source rightly lacks it.
func TestJournalReadWindowFindsALoggedEntry(t *testing.T) {
	adapters := nativePlatformSourceAdapters(execNativeCommandRunner{})
	source := adapters["linux/system-journal"].(*journalSource)
	if _, err := source.Describe(context.Background()); err != nil {
		t.Skipf("journalctl unavailable: %v", err)
	}
	if _, err := os.Stat("/usr/bin/logger"); err != nil {
		t.Skip("logger unavailable")
	}
	// journalctl run by a user outside the journal groups shows only that
	// user's own journal and says so on stderr.
	var probeErr strings.Builder
	probe := exec.Command("journalctl", "--system", "-n", "1", "-o", "cat")
	probe.Stderr = &probeErr
	if err := probe.Run(); err != nil || strings.Contains(probeErr.String(), "insufficient permissions") || strings.Contains(probeErr.String(), "not seeing messages") {
		t.Skipf("system journal not readable by this user: %v %s", err, probeErr.String())
	}
	tag := fmt.Sprintf("oatestlognative%d", time.Now().UnixNano())
	from := time.Now().Add(-time.Minute)
	ctx := t.Context()
	// Follow the journal for the tag from before the write, so the entry is
	// seen once journald stores it, whichever process runs first.
	follow := exec.CommandContext(ctx, "journalctl", "-f", "-q", "-o", "cat", "-t", tag, "--since", fmt.Sprintf("@%d", from.Unix()))
	followed, err := follow.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := follow.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		//unchecked: the follower is stopped here and its exit carries nothing
		_ = follow.Process.Kill()
		_ = follow.Wait()
	})
	if out, err := exec.Command("/usr/bin/logger", "-t", tag, "window entry "+tag).CombinedOutput(); err != nil {
		t.Skipf("logger: %v %s", err, out)
	}
	if line, err := bufio.NewReader(followed).ReadString('\n'); err != nil || strings.TrimSpace(line) != "window entry "+tag {
		t.Fatalf("the journal did not store the entry: %q %v", line, err)
	}
	find := func(entries []SourceEntry) int {
		for i, entry := range entries {
			if entry.Record.Attrs["SYSLOG_IDENTIFIER"] == tag {
				return i
			}
		}
		return -1
	}
	var entries []SourceEntry
	searched := []string{}
	for _, id := range []string{"linux/system-journal", "linux/user-journal"} {
		candidate := adapters[id].(*journalSource)
		found, _, err := candidate.readWindow(ctx, from, time.Now().Add(time.Minute), true, 10000)
		if errors.Is(err, ErrSourcePermissionDenied) {
			t.Skipf("%s not readable: %v", id, err)
		}
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		searched = append(searched, fmt.Sprintf("%s: %d entries", id, len(found)))
		if find(found) >= 0 {
			source, entries = candidate, found
			break
		}
	}
	if i := find(entries); i < 0 || entries[i].Record.Msg != "window entry "+tag {
		t.Fatalf("logged entry not found (%s)", strings.Join(searched, "; "))
	}
	t.Logf("found in %s", source.id)
	entries, _, err = source.readWindow(ctx, from, time.Now().Add(time.Minute), false, 10000)
	if err != nil || find(entries) < 0 {
		t.Fatalf("oldest-first window: %d entries, %v", len(entries), err)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Record.Time < entries[i-1].Record.Time && len(entries[i].Record.Time) == len(entries[i-1].Record.Time) {
			t.Fatalf("oldest-first window out of order at %d", i)
		}
	}
	early, _, err := source.readWindow(ctx, from.Add(-time.Hour), from.Add(-59*time.Minute), true, 100)
	if err != nil || find(early) >= 0 {
		t.Fatalf("earlier window: %v", err)
	}
}
