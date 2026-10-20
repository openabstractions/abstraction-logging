package service

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

const gapFixtureMaxUse int64 = 64 << 20

type gapFixtureSegment struct {
	rows    []string
	raw     []byte
	stamp   time.Duration
	damaged bool
	other   bool
}

type gapServiceFixture struct {
	path, program string
	now           time.Time
	members       []string
	report        func(error)
}

// Store-owned row encoding supplies the attributed row format. Each segment
// is a real sealed gzip member, with its native logical position in its name.
// The tests serve the files through the normal tiered store and IPC host.
func seedGapService(t *testing.T, segments ...gapFixtureSegment) gapServiceFixture {
	t.Helper()
	account, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	app, err := logstore.PrepareApplicationResource(filepath.Join(dir, "gap-fixture-app.exe"))
	if err != nil {
		t.Fatal(err)
	}
	emitter := logstore.Emitter{Version: 1, Account: account.Uid, Program: app.Program, Key: app.CapturedFileKey}
	encoder, err := logstore.OpenRetainedFileSink(filepath.Join(dir, "row-format"), logstore.LogsRetention{MaxUse: gapFixtureMaxUse})
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	f := gapServiceFixture{path: filepath.Join(dir, "rows"), program: app.Program, now: time.Now().UTC().Truncate(time.Second)}
	archive := f.path + ".history"
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	base := int64(0)
	rowTime := f.now.Add(-4 * time.Minute)
	for _, segment := range segments {
		if at := f.now.Add(segment.stamp); segment.stamp != 0 && rowTime.Before(at) {
			rowTime = at
		}
		var plain, gzipBytes bytes.Buffer
		plain.Write(segment.raw)
		owner := emitter
		if segment.other {
			other, err := logstore.PrepareApplicationResource(filepath.Join(dir, "gap-fixture-other.exe"))
			if err != nil {
				t.Fatal(err)
			}
			owner.Program, owner.Key = other.Program, other.CapturedFileKey
		}
		for _, msg := range segment.rows {
			rowTime = rowTime.Add(time.Second)
			row := logstore.Record{Schema: 1, Time: logstore.At(rowTime), Level: logstore.LevelWarn, Msg: msg}
			if msg == "after" {
				row.Attrs = map[string]string{"fixture.private": "private text after a gap"}
			}
			line, err := encoder.EncodeAttributedExact(row, owner, logstore.MaxHistoryScanBytes)
			if err != nil {
				t.Fatal(err)
			}
			plain.Write(line)
		}
		writer := gzip.NewWriter(&gzipBytes)
		if _, err := writer.Write(plain.Bytes()); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		member := filepath.Join(archive, fmt.Sprintf("%020d.jsonl.gz", base))
		if err := os.WriteFile(member, gzipBytes.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		at := f.now.Add(segment.stamp)
		if err := os.Chtimes(member, at, at); err != nil {
			t.Fatal(err)
		}
		f.members = append(f.members, member)
		base += int64(plain.Len())
		if segment.damaged {
			f.damage(t, len(f.members)-1)
		}
	}
	return f
}

func (f gapServiceFixture) damage(t *testing.T, segment int) {
	t.Helper()
	path := f.members[segment]
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	disk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Damage the CRC of a complete member, rather than a torn tail that the
	// legitimate startup recovery is allowed to truncate.
	disk[len(disk)-8] ^= 0x80
	if err := os.WriteFile(path, disk, 0o600); err != nil {
		t.Fatal(err)
	}
	at := info.ModTime().Add(time.Second)
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func (f gapServiceFixture) serve(t *testing.T, policy ApplicationHistoryPolicy) (*logstore.FileSink, string) {
	t.Helper()
	maxUse := gapFixtureMaxUse
	sink, err := logstore.OpenTieredFileSink(f.path, logstore.ResolvedLogsRetention{MaxUse: &maxUse}, logstore.TierPolicy{
		Now: func() time.Time { return f.now }, BatchInterval: time.Hour, Report: f.report,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, endpoint, _, _, _ := applicationTestHostWithSink(t, policy, sink)
	return sink, endpoint
}

func (f gapServiceFixture) viewSelection() wire.ViewSelection {
	return wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: wire.FormatTimestamp(f.now.Add(-5 * time.Minute))}
}

func (f gapServiceFixture) completeTarget() wire.ApplicationLogTarget {
	return wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionOneApp, Program: f.program}
}

func firstGapEmitterDecisionOnly() (ApplicationHistoryPolicy, *atomic.Int32) {
	policy := appPermit()
	var checks atomic.Int32
	policy.Check = func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		allowed := make([]bool, len(q.Emitters))
		if len(q.Emitters) == 1 {
			allowed[0] = checks.Add(1) == 1
		}
		return allowed, nil
	}
	return policy, &checks
}

func TestViewSavedHistoryGapContinues(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lost    []int
		want    []string
		late    bool
		removed bool
	}{
		{name: "start", lost: []int{0}, want: []string{"after", "middle"}},
		{name: "middle", lost: []int{1}, want: []string{"after", "before"}},
		{name: "end", lost: []int{2}, want: []string{"middle", "before"}},
		{name: "adjacent", lost: []int{0, 1}, want: []string{"after"}},
		{name: "discovered_during_read", lost: []int{1}, want: []string{"after", "before"}, late: true},
		{name: "removed_middle", lost: []int{1}, want: []string{"after", "before"}, removed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"middle"}}, gapFixtureSegment{rows: []string{"after"}})
			lose := func() {
				for _, i := range tc.lost {
					if tc.removed {
						if err := os.Remove(f.members[i]); err != nil {
							t.Fatal(err)
						}
					} else {
						f.damage(t, i)
					}
				}
			}
			if !tc.late {
				lose()
			}
			_, endpoint := f.serve(t, appPermit())
			if tc.late {
				lose()
			}
			reader := wire.NewViewReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
			page, err := reader.Read(f.viewSelection(), "", 64)
			if err != nil || page.Outcome != wire.ViewOutcomePage || !page.AtEnd || !slices.Equal(page.Gaps, []string{"oa"}) {
				t.Fatalf("view over saved gap: %+v, %v", page, err)
			}
			var got []string
			for _, row := range page.Rows {
				got = append(got, row.Record.Msg)
				if row.Source != "oa" || row.Tier != wire.ViewTierDisk || row.Record.Attrs["fixture.private"] != "" {
					t.Fatalf("unexpected row projection: %+v", row)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("view rows %q, want %q", got, tc.want)
			}
		})
	}
}

func TestViewSavedHistoryGapKeepsOlderPaging(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"oldest", "before"}}, gapFixtureSegment{rows: []string{"missing"}, damaged: true},
		gapFixtureSegment{rows: []string{"after"}}, gapFixtureSegment{rows: []string{"also missing"}, damaged: true}, gapFixtureSegment{rows: []string{"newest"}})
	_, endpoint := f.serve(t, appPermit())
	reader := wire.NewViewReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	cursor := ""
	for i, want := range []string{"newest", "after", "before", "oldest"} {
		page, err := reader.Read(f.viewSelection(), cursor, 1)
		if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Rows) != 1 || page.Rows[0].Record.Msg != want {
			t.Fatalf("page %d: %+v, %v, want %q", i, page, err, want)
		}
		if (i == 0 || len(page.Gaps) > 0) && !slices.Equal(page.Gaps, []string{"oa"}) {
			t.Fatalf("page %d gap sources: %q, want oa once", i, page.Gaps)
		}
		if i < 3 && (page.AtEnd || page.Next == "" || page.Next == cursor) {
			t.Fatalf("older page cannot continue: %+v", page)
		}
		if i == 3 && !page.AtEnd {
			end, err := reader.Read(f.viewSelection(), page.Next, 1)
			if err != nil || end.Outcome != wire.ViewOutcomePage || !end.AtEnd || len(end.Rows) != 0 {
				t.Fatalf("terminal page repeats an older row or cursor: %+v, %v", end, err)
			}
		}
		cursor = page.Next
	}
}

func TestViewSavedHistoryGapRechecksTheSameEmitter(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"missing"}, damaged: true},
		gapFixtureSegment{rows: []string{"after"}})
	policy, checks := firstGapEmitterDecisionOnly()
	_, endpoint := f.serve(t, policy)
	reader := wire.NewViewReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	// Keep both fixture rows inside one time stretch to isolate the gap's rights recheck.
	selection := f.viewSelection()
	selection.Since = wire.FormatTimestamp(f.now.Add(-4*time.Minute - 30*time.Second))
	selection.Until = wire.FormatTimestamp(f.now)
	page, err := reader.Read(selection, "", 64)
	if err != nil || page.Outcome != wire.ViewOutcomePage || len(page.Rows) != 1 || page.Rows[0].Record.Msg != "before" ||
		!slices.Equal(page.Gaps, []string{"oa"}) || checks.Load() != 2 {
		t.Fatalf("view after policy changed at a gap: %s, rows %v, gaps %q, policy calls %d, error %v", page.Outcome, page.Rows, page.Gaps, checks.Load(), err)
	}
}

func TestSavedHistorySkipChecksNativeProgress(t *testing.T) {
	for _, tc := range []struct {
		start, skip, cursor string
		want                bool
	}{
		{start: "epoch:9", skip: "epoch:10", want: true},
		{start: "epoch:9", skip: "epoch:9"},
		{start: "epoch:9", skip: "epoch:8"},
		{start: "epoch:9", skip: "other:10"},
		{start: "epoch:9", skip: "epoch:010"},
		{start: "epoch:9"},
		{start: "epoch:9", skip: "epoch:11", cursor: "epoch:7", want: true},
		{start: "epoch:9", skip: "epoch:11", cursor: "epoch:10"},
		{start: "epoch:9", skip: "epoch:11", cursor: "other:7"},
	} {
		scan := logstore.HistoryScan{Outcome: wire.PageOutcomeGap, Start: tc.start, SkipTo: tc.skip}
		if got := historySkipForward(scan, tc.cursor); got != tc.want {
			t.Errorf("native progress %q to %q at %q: %t, want %t", tc.start, tc.skip, tc.cursor, got, tc.want)
		}
	}
}

func TestViewSavedHistoryGapKeepsSeekWindow(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"outside the requested window"}, stamp: -4 * time.Minute},
		gapFixtureSegment{rows: []string{"missing"}, stamp: -45 * time.Second, damaged: true},
		gapFixtureSegment{rows: []string{"inside the requested window"}, stamp: -30 * time.Second})
	_, endpoint := f.serve(t, appPermit())
	reader := wire.NewViewReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	selection := f.viewSelection()
	selection.Since = wire.FormatTimestamp(f.now.Add(-50 * time.Second))
	page, err := reader.Read(selection, "", 64)
	if err != nil || page.Outcome != wire.ViewOutcomePage || !page.AtEnd || !slices.Equal(page.Gaps, []string{"oa"}) ||
		len(page.Rows) != 1 || page.Rows[0].Record.Msg != "inside the requested window" {
		t.Fatalf("view seeking into a saved gap: %+v, %v", page, err)
	}
}

func TestViewSavedHistoryGapSharesScanLimit(t *testing.T) {
	saved := viewScanMax
	viewScanMax = 2
	t.Cleanup(func() { viewScanMax = saved })
	f := seedGapService(t, gapFixtureSegment{rows: []string{"first", "second"}},
		gapFixtureSegment{rows: []string{"missing"}, damaged: true}, gapFixtureSegment{rows: []string{"third", "fourth"}})
	_, endpoint := f.serve(t, appPermit())
	reader := wire.NewViewReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	page, err := reader.Read(f.viewSelection(), "", 64)
	// An interrupted first stretch does not offer a partial page or a
	// continuation. Crossing the gap cannot reset the original row limit.
	if err != nil || page.Outcome != wire.ViewOutcomePage || !page.AtEnd || len(page.Rows) != 0 || !slices.Equal(page.Gaps, []string{"oa"}) {
		t.Fatalf("view scan limit across a saved gap: %+v, %v", page, err)
	}
}

func TestReadCompleteRefusesSavedHistoryGap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lost    int
		removed bool
	}{
		{name: "start", lost: 0},
		{name: "middle", lost: 1},
		{name: "end", lost: 2},
		{name: "removed_inside_one_page", lost: 1, removed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			middleStamp := time.Duration(0)
			if tc.removed {
				middleStamp = -2 * time.Hour
			}
			f := seedGapService(t, gapFixtureSegment{rows: []string{"first", "second"}}, gapFixtureSegment{rows: []string{"middle"}, stamp: middleStamp}, gapFixtureSegment{rows: []string{"after"}})
			sink, endpoint := f.serve(t, appPermit())
			reader := wire.NewApplicationHistoryReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
			first, err := reader.ReadComplete(f.completeTarget(), "", 1, 65536)
			if err != nil || first.Outcome != wire.CompleteLogOutcomePage || first.Next == "" || len(first.Records) != 1 || first.Records[0].Msg != "first" || first.AtEnd {
				t.Fatalf("prepare a valid continued cursor: %+v, %v", first, err)
			}
			if tc.removed {
				if err := sink.SetRetention(logstore.LogsRetention{MaxUse: gapFixtureMaxUse, MaxRetention: time.Hour}); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(f.members[tc.lost]); !os.IsNotExist(err) {
					t.Fatalf("the retention owner did not remove the middle range: %v", err)
				}
			} else {
				f.damage(t, tc.lost)
			}
			for _, cursor := range []string{"", first.Next} {
				page, err := reader.ReadComplete(f.completeTarget(), cursor, 64, 65536)
				if err != nil || page.Outcome != wire.CompleteLogOutcomeGap || len(page.Records) != 0 || page.Next != cursor || page.AtEnd {
					t.Errorf("ReadComplete with continued=%t: %+v, %v", cursor != "", page, err)
				}
			}
		})
	}
}

func TestReadCompleteStartsAtEarliestRetainedHistory(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"expired"}, stamp: -2 * time.Hour}, gapFixtureSegment{rows: []string{"kept"}})
	sink, endpoint := f.serve(t, appPermit())
	if err := sink.SetRetention(logstore.LogsRetention{MaxUse: gapFixtureMaxUse, MaxRetention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.members[0]); !os.IsNotExist(err) {
		t.Fatalf("the retention owner did not remove the leading range: %v", err)
	}
	reader := wire.NewApplicationHistoryReaderClient(waitingFrameClient(endpoint)).WithContext(t.Context())
	page, err := reader.ReadComplete(f.completeTarget(), "", 64, 65536)
	if err != nil || page.Outcome != wire.CompleteLogOutcomePage || len(page.Records) != 1 || page.Records[0].Msg != "kept" || !page.AtEnd {
		t.Fatalf("fresh ReadComplete over retained history: %+v, %v", page, err)
	}
}

func TestPublishedSavedHistoryGapKeepsCursor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		lost    int
		removed bool
	}{
		{name: "first_damaged", lost: 0},
		{name: "middle_damaged", lost: 1},
		{name: "removed_middle", lost: 1, removed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"missing"}}, gapFixtureSegment{rows: []string{"after"}})
			if tc.removed {
				if err := os.Remove(f.members[tc.lost]); err != nil {
					t.Fatal(err)
				}
			} else {
				f.damage(t, tc.lost)
			}
			_, endpoint := f.serve(t, appPermit())
			transport := waitingFrameClient(endpoint)
			wholeRead := wire.NewHistoryReaderClient(transport).WithContext(t.Context())
			wholeObserve := wire.NewHistoryObserverClient(transport).WithContext(t.Context())
			appRead := wire.NewApplicationHistoryReaderClient(transport).WithContext(t.Context())
			appObserve := wire.NewApplicationHistoryObserverClient(transport).WithContext(t.Context())
			type result struct {
				outcome, next string
				rows          []wire.Record
				end           bool
				err           error
			}
			for _, method := range []struct {
				name string
				read func(string) result
			}{
				{"reader@1/Read", func(cursor string) result {
					p, err := wholeRead.Read(cursor, 64, 65536)
					return result{p.Outcome.String(), p.Next, p.Records, p.AtEnd, err}
				}},
				{"observer@1/Observe", func(cursor string) result {
					p, err := wholeObserve.Observe(cursor, 64, 65536, 0)
					return result{p.Outcome.String(), p.Next, p.Records, p.AtEnd, err}
				}},
				{"reader@2/Read", func(cursor string) result {
					p, err := appRead.Read(f.completeTarget(), cursor, 64, 65536)
					return result{p.Outcome.String(), p.Next, p.Records, p.AtEnd, err}
				}},
				{"observer@2/Observe", func(cursor string) result {
					p, err := appObserve.Observe(f.completeTarget(), cursor, 64, 65536, 0)
					return result{p.Outcome.String(), p.Next, p.Records, p.AtEnd, err}
				}},
			} {
				t.Run(method.name, func(t *testing.T) {
					cursor := ""
					if tc.lost != 0 {
						prefix := method.read(cursor)
						if prefix.err != nil || prefix.outcome != "page" || prefix.end || prefix.next == "" || len(prefix.rows) != 1 || prefix.rows[0].Msg != "before" {
							t.Fatalf("healthy prefix: outcome %s, rows %v, end %t, error %v", prefix.outcome, prefix.rows, prefix.end, prefix.err)
						}
						cursor = prefix.next
					}
					for range 2 {
						gap := method.read(cursor)
						if gap.err != nil || gap.outcome != "gap" || gap.end || gap.next != cursor || len(gap.rows) != 0 {
							t.Fatalf("gap outcome %s, rows %v, end %t, kept cursor %t, error %v", gap.outcome, gap.rows, gap.end, gap.next == cursor, gap.err)
						}
					}
				})
			}
		})
	}
}

func TestPublishedLoggingReadersRefuseSkipGapMethod(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"fixture"}})
	_, endpoint := f.serve(t, appPermit())
	transport := frameClient(endpoint).WithContext(t.Context())
	for _, contract := range []string{"abstraction.logging/reader@1", "abstraction.logging/reader@2"} {
		// The preview intentionally has no generated client for this method.
		frame := fmt.Sprintf(`{"version":1,"service":%q,"method":"SkipGap","arguments":{"cursor":""}}`, contract)
		response, err := transport.ExchangeFrame([]byte(frame))
		if err != nil {
			t.Fatal(err)
		}
		var reply struct {
			Version int
			Service string
			Method  string
			OK      bool
			Payload struct{ Code wire.ServiceErrorCode }
		}
		if err := json.Unmarshal(response, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Version != 1 || reply.Service != contract || reply.Method != "SkipGap" || reply.OK || reply.Payload.Code != wire.ServiceErrorCodeUnknownMethod {
			t.Fatalf("%s SkipGap response: %+v", contract, reply)
		}
	}
}
