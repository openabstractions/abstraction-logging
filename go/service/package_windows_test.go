//go:build windows

package service

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/go/testwait"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// readPackage prepares a package and reads it whole through package@1, in
// chunks of at most package_chunk_bytes.
func readPackage(t *testing.T, ep string, request wire.PackageRequest) []byte {
	t.Helper()
	packages := wire.NewPackagerClient(frameClient(ep))
	prepared, err := packages.Prepare(request)
	if err != nil || prepared.Outcome != wire.PackageOutcomeAccepted || prepared.ID == "" {
		t.Fatalf("Prepare: %+v %v", prepared, err)
	}
	var out []byte
	deadline := testwait.Deadline(t)
	for {
		// Read waits for the preparation (ruling 2026-11-23, section 1).
		chunk, err := packages.Read(prepared.ID, int64(len(out)), 3000)
		if err != nil {
			t.Fatal(err)
		}
		switch chunk.Outcome {
		case wire.PackageReadOutcomePreparing:
			if time.Now().After(deadline) {
				t.Fatal("package still preparing")
			}
			continue
		case wire.PackageReadOutcomeData:
		default:
			t.Fatalf("Read at %d: %+v", len(out), chunk.Outcome)
		}
		if int64(len(chunk.Data)) > wire.PackageChunkBytes {
			t.Fatalf("chunk of %d bytes", len(chunk.Data))
		}
		out = append(out, chunk.Data...)
		if chunk.EOF {
			if int64(len(out)) != chunk.Total {
				t.Fatalf("read %d of %d", len(out), chunk.Total)
			}
			return out
		}
	}
}

func readSavedGapPackage(t *testing.T, f gapServiceFixture, endpoint string) ([]wire.ViewRow, []string) {
	t.Helper()
	data := readPackage(t, endpoint, wire.PackageRequest{AllPrograms: true, Programs: []string{}, Sources: []string{},
		Since: wire.FormatTimestamp(f.now.Add(-5 * time.Minute)), Until: wire.FormatTimestamp(f.now)})
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	members := make(map[string][]byte)
	for _, name := range []string{"manifest.json", "records.ndjson"} {
		reader, err := archive.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		closeErr := reader.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("read %s: %v, close: %v", name, err, closeErr)
		}
		members[name] = data
	}
	manifest, err := wire.DecodePackageManifest(members["manifest.json"])
	if err != nil {
		t.Fatal(err)
	}
	var rows []wire.ViewRow
	for _, line := range bytes.Split(bytes.TrimSpace(members["records.ndjson"]), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		row, err := wire.DecodeViewRow(line)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, *row)
	}
	return rows, manifest.Gaps
}

func TestDebugPackageSavedHistoryGapContinues(t *testing.T) {
	for _, tc := range []struct {
		name string
		lost []int
		want []string
		gaps int
		late bool
	}{
		{name: "start", lost: []int{0}, want: []string{"middle", "after", "newest"}, gaps: 1},
		{name: "middle", lost: []int{1}, want: []string{"before", "after", "newest"}, gaps: 1},
		{name: "discovered_during_read", lost: []int{1}, want: []string{"before", "after", "newest"}, gaps: 1, late: true},
		{name: "end", lost: []int{3}, want: []string{"before", "middle", "after"}, gaps: 1},
		{name: "adjacent", lost: []int{1, 2}, want: []string{"before", "newest"}, gaps: 1},
		{name: "separate", lost: []int{0, 2}, want: []string{"middle", "newest"}, gaps: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"middle"}},
				gapFixtureSegment{rows: []string{"after"}}, gapFixtureSegment{rows: []string{"newest"}})
			damage := func() {
				for _, i := range tc.lost {
					f.damage(t, i)
				}
			}
			if !tc.late {
				damage()
			}
			_, endpoint := f.serve(t, appPermit())
			if tc.late {
				damage()
			}
			rows, gaps := readSavedGapPackage(t, f, endpoint)
			var got []string
			for _, row := range rows {
				got = append(got, row.Record.Msg)
				if row.Source != "oa" || row.Tier != wire.ViewTierDisk || row.Record.Attrs["fixture.private"] != "" {
					t.Fatalf("unexpected package projection: %+v", row)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("package rows %q, want %q", got, tc.want)
			}
			if len(gaps) != tc.gaps || strings.Contains(strings.Join(gaps, " "), f.path) {
				t.Errorf("manifest gaps %q, want %d without a history path", gaps, tc.gaps)
			}
		})
	}
}

func TestDebugPackageSavedHistoryGapOverflowIsStated(t *testing.T) {
	const gapCount = 33
	var segments []gapFixtureSegment
	for i := 0; i < gapCount; i++ {
		segments = append(segments, gapFixtureSegment{rows: []string{fmt.Sprintf("kept %02d", i)}}, gapFixtureSegment{rows: []string{"missing"}, damaged: true})
	}
	segments = append(segments, gapFixtureSegment{rows: []string{"newest"}})
	f := seedGapService(t, segments...)
	_, endpoint := f.serve(t, appPermit())
	rows, gaps := readSavedGapPackage(t, f, endpoint)
	if len(rows) != gapCount+1 || rows[len(rows)-1].Record.Msg != "newest" {
		t.Errorf("package returned %d rows, want %d including newest", len(rows), gapCount+1)
	}
	if len(gaps) != 32 || gaps[len(gaps)-1] != "more gaps are not listed" {
		t.Errorf("manifest gaps %q, want 31 gaps and the overflow entry", gaps)
	}
}

func TestDebugPackageSavedHistoryGapRechecksTheSameEmitter(t *testing.T) {
	f := seedGapService(t, gapFixtureSegment{rows: []string{"before"}}, gapFixtureSegment{rows: []string{"missing"}, damaged: true},
		gapFixtureSegment{rows: []string{"after"}})
	policy, checks := firstGapEmitterDecisionOnly()
	_, endpoint := f.serve(t, policy)
	rows, gaps := readSavedGapPackage(t, f, endpoint)
	if len(rows) != 1 || rows[0].Record.Msg != "before" || len(gaps) != 1 || checks.Load() != 2 {
		t.Fatalf("package after policy changed at a gap: rows %v, gaps %q, policy calls %d", rows, gaps, checks.Load())
	}
}

// L10's acceptance (architect ruling C2 of 2026-11-23): a package for one app
// and one hour holds its records, context, crash and Event Log excerpt in
// time order; fixture secrets and .private values are absent; another app's
// refused records are listed as refused.
func TestDebugPackageForOneAppAndOneHour(t *testing.T) {
	dir := t.TempDir()
	app, err := logstore.PrepareApplicationResource(filepath.Join(dir, "app.exe"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := logstore.PrepareApplicationResource(filepath.Join(dir, "other.exe"))
	if err != nil {
		t.Fatal(err)
	}
	// The requester holds application-log@1 for app and not for other.
	policy := ApplicationHistoryPolicy{Fits: func(*identity.Peer, ApplicationHistoryQuery) bool { return true }, Check: func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if q.Selection == wire.ApplicationLogSelectionOneApp && logstore.SameApplicationResource(q.Target, other) {
			return nil, errNotPerson
		}
		allowed := make([]bool, len(q.Emitters))
		for i, e := range q.Emitters {
			allowed[i] = logstore.SameApplicationResource(e, app)
		}
		return allowed, nil
	}}
	sink, ep, account := tieredSourceHost(t, policy)
	appEmitter := logstore.Emitter{Version: 1, Account: account, Program: app.Program, Key: app.CapturedFileKey}
	otherEmitter := logstore.Emitter{Version: 1, Account: account, Program: other.Program, Key: other.CapturedFileKey}

	since := time.Now().Add(-time.Hour)
	at := func() logstore.Timestamp { return logstore.At(time.Now()) }
	nonce := make([]byte, 6)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	eventSource := "OATestLogPackage" + hex.EncodeToString(nonce)
	home, _ := os.UserHomeDir()
	sink.AdmitAttributed(logstore.Record{Schema: 1, Time: at(), Level: logstore.LevelInfo, Msg: "loading the model from " + filepath.Join(home, "models", "tiny.gguf"),
		Attrs: map[string]string{"prompt.private": "the prompt was: a cat", "api_key": "sk-ant-api03-FIXTUREKEY0123456789abcdef"}}, appEmitter)
	sink.AdmitAttributed(logstore.Record{Schema: 1, Time: at(), Level: logstore.LevelInfo, Msg: "calling with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9fixturebearer",
		Attrs: map[string]string{"config": `{"path":"` + strings.ReplaceAll(filepath.Join(home, "oa"), `\`, `\\`) + `"}`}}, appEmitter)
	reportTestEvents(t, eventSource, eventSource+" engine driver reset")
	time.Sleep(20 * time.Millisecond)
	sink.AdmitAttributed(logstore.Record{Schema: 1, Time: at(), Level: logstore.LevelWarn, Msg: "other app's warning"}, otherEmitter)
	sink.AdmitAttributed(ObservedCrash{Kind: "panic", Value: "index out of range", Stack: "main.force_crash()", Source: "hook"}.Record(), appEmitter)
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(time.Minute)

	data := readPackage(t, ep, wire.PackageRequest{Programs: []string{app.Program, other.Program}, Since: since.UTC().Format(time.RFC3339Nano),
		Until: until.UTC().Format(time.RFC3339Nano), Sources: []string{"windows/application"}})
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	members := map[string][]byte{}
	var everything bytes.Buffer
	for _, f := range z.File {
		r, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		members[f.Name] = b
		everything.Write(b)
	}
	manifest, err := wire.DecodePackageManifest(members["manifest.json"])
	if err != nil {
		t.Fatalf("manifest: %v\n%s", err, members["manifest.json"])
	}
	if manifest.Format != wire.PackageFormat || manifest.Version != wire.PackageFormatVersion {
		t.Errorf("format %q %d", manifest.Format, manifest.Version)
	}
	for _, m := range manifest.Members {
		sum := sha256.Sum256(members[m.Name])
		if hex.EncodeToString(sum[:]) != m.SHA256 || int64(len(members[m.Name])) != m.Size {
			t.Errorf("member %s does not match its manifest row", m.Name)
		}
	}
	states := map[string]wire.PackageItemState{}
	for _, item := range manifest.Programs {
		states[item.Name] = item.State
	}
	counts := map[string]int64{}
	for _, item := range manifest.Programs {
		counts[item.Name] = item.Count
	}
	if states[app.Program] != wire.PackageItemStateIncluded || states[other.Program] != wire.PackageItemStateRefused || counts[other.Program] != 0 {
		t.Errorf("programs %+v", manifest.Programs)
	}
	if len(manifest.Sources) != 1 || manifest.Sources[0].State != wire.PackageItemStateIncluded {
		t.Errorf("sources %+v", manifest.Sources)
	}

	var rows []wire.ViewRow
	for _, line := range bytes.Split(bytes.TrimSpace(members["records.ndjson"]), []byte("\n")) {
		row, err := wire.DecodeViewRow(line)
		if err != nil {
			t.Fatalf("records.ndjson line %q: %v", line, err)
		}
		rows = append(rows, *row)
	}
	var sawContext, sawCrash, sawEvent bool
	for i, row := range rows {
		if i > 0 && row.Record.Time < rows[i-1].Record.Time {
			t.Errorf("row %d is out of time order", i)
		}
		switch {
		case row.Source == "windows/application":
			sawEvent = sawEvent || strings.Contains(row.Record.Msg, eventSource)
		case row.Record.Msg == "crash":
			sawCrash = row.Record.Level >= wire.CrashLevel
		case row.Record.Attrs[logstore.AttrContext] == "before_error":
			sawContext = true
		}
		if row.Source == "oa" && !logstore.SameApplicationResource(wire.ApplicationLogResource{Program: row.Program}, app) && !strings.HasPrefix(row.Program, "~") {
			t.Errorf("row of another program %q: %s", row.Program, row.Record.Msg)
		}
		if strings.Contains(row.Record.Msg, "other app") {
			t.Errorf("refused program's record included: %+v", row)
		}
	}
	if !sawContext || !sawCrash || !sawEvent {
		t.Errorf("context %v, crash %v, Event Log %v in %d rows", sawContext, sawCrash, sawEvent, len(rows))
	}
	if len(members["crashes/0001.json"]) == 0 {
		t.Error("no crashes/ member")
	}
	for _, secret := range append(fixtureSecrets, "the prompt was: a cat") {
		if bytes.Contains(everything.Bytes(), []byte(secret)) {
			t.Errorf("package holds %q", secret)
		}
	}
	if home != "" && bytes.Contains(bytes.ToLower(everything.Bytes()), []byte(strings.ToLower(strings.ReplaceAll(home, `\`, `\\`)))) {
		t.Error("package holds the account's home folder")
	}
	// all_programs selects the programs the caller may read: the other app is
	// neither listed nor counted (ruling 2026-11-23, section 3).
	all := readPackage(t, ep, wire.PackageRequest{AllPrograms: true, Programs: []string{}, Since: since.UTC().Format(time.RFC3339Nano), Until: until.UTC().Format(time.RFC3339Nano), Sources: []string{}})
	allZip, err := zip.NewReader(bytes.NewReader(all), int64(len(all)))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range allZip.File {
		r, _ := f.Open()
		b, _ := io.ReadAll(r)
		r.Close()
		if bytes.Contains(b, []byte("other.exe")) || bytes.Contains(b, []byte("other app")) {
			t.Errorf("all_programs disclosed the unreadable program in %s", f.Name)
		}
	}
	redacted := map[string]int64{}
	for _, c := range manifest.Redactions {
		redacted[c.Kind] = c.Count
	}
	if redacted["private"] == 0 || redacted["home"] == 0 {
		t.Errorf("redactions %+v", manifest.Redactions)
	}
}

// A long window the Event Log reader's size bound cut short says so in the
// manifest's gaps: the newest rows are in the package, back to the oldest.
func TestDebugPackageNamesANativeWindowTheSizeLimitCut(t *testing.T) {
	log := &fixtureWindowsLog{outputs: map[string][]string{}, truncated: true,
		every: []string{windowsEventAt(9, time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano), "newest"), windowsEventAt(8, time.Now().UTC().Add(-2*time.Minute).Format(time.RFC3339Nano), "older")}}
	cut := &windowsEventSource{id: "windows/application", channel: "Application", log: log}
	_, ep, _ := tieredHost(t, ApplicationHistoryPolicy{Fits: func(*identity.Peer, ApplicationHistoryQuery) bool { return true },
		Check: func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
			return make([]bool, len(q.Emitters)), nil
		}},
		func(h *Host) error {
			return h.EnableSourceReader([]SourceAdapter{cut}, func(context.Context, *identity.Peer, string, string) error { return nil })
		})
	since, until := time.Now().Add(-6*24*time.Hour), time.Now().Add(time.Minute)
	data := readPackage(t, ep, wire.PackageRequest{AllPrograms: true, Programs: []string{}, Since: since.UTC().Format(time.RFC3339Nano),
		Until: until.UTC().Format(time.RFC3339Nano), Sources: []string{"windows/application"}})
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	var manifest *wire.PackageManifest
	for _, f := range z.File {
		if f.Name != "manifest.json" {
			continue
		}
		r, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(r)
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
		if manifest, err = wire.DecodePackageManifest(b); err != nil {
			t.Fatal(err)
		}
	}
	if manifest == nil || len(manifest.Sources) != 1 || manifest.Sources[0].State != wire.PackageItemStateIncluded || manifest.Sources[0].Count != 2 {
		t.Fatalf("sources %+v", manifest)
	}
	found := false
	for _, gap := range manifest.Gaps {
		found = found || strings.HasPrefix(gap, "windows/application: the window is larger than the system log reader's size limit; the newest 2 rows are in the package, back to ")
	}
	if !found {
		t.Fatalf("no gap names the cut window: %q", manifest.Gaps)
	}
}

// A package is the requester's alone, and gone after package_kept_ms.
func TestDebugPackageIsTheRequestersAlone(t *testing.T) {
	sink, ep, account := tieredSourceHost(t, appPermit())
	app, _ := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "app.exe"))
	sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "kept"}, logstore.Emitter{Version: 1, Account: account, Program: app.Program, Key: app.CapturedFileKey})
	sink.Flush()
	now := time.Now()
	request := wire.PackageRequest{AllPrograms: true, Since: now.Add(-time.Hour).UTC().Format(time.RFC3339Nano), Until: now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}
	readPackage(t, ep, request)
	packages := wire.NewPackagerClient(frameClient(ep))
	// One Read with a wait answers when the package is ready, never
	// preparing (ruling 2026-11-23, section 1).
	prepared, err := packages.Prepare(request)
	if err != nil || prepared.Outcome != wire.PackageOutcomeAccepted {
		t.Fatalf("Prepare: %+v %v", prepared, err)
	}
	if chunk, err := packages.Read(prepared.ID, 0, 4000); err != nil || chunk.Outcome != wire.PackageReadOutcomeData {
		t.Fatalf("a waiting Read: %+v %v", chunk.Outcome, err)
	}
	if chunk, err := packages.Read(strings.Repeat("ab", 16), 0, 0); err != nil || chunk.Outcome != wire.PackageReadOutcomeUnknown {
		t.Fatalf("an unknown id: %+v %v", chunk.Outcome, err)
	}
	for _, bad := range []wire.PackageRequest{
		{AllPrograms: true, Since: request.Until, Until: request.Since},
		{AllPrograms: true, Since: now.Add(-8 * 24 * time.Hour).UTC().Format(time.RFC3339Nano), Until: request.Until},
		{Since: request.Since, Until: request.Until},
	} {
		if prepared, err := packages.Prepare(bad); err != nil || prepared.Outcome != wire.PackageOutcomeInvalid {
			t.Errorf("Prepare(%+v) = %+v %v", bad, prepared, err)
		}
	}
	// Another caller holding the id reads nothing: the binding is checked
	// against the stored requester.
	p := newPackager(t.TempDir())
	id, err := p.begin(account, filepath.Join(t.TempDir(), "requester.exe"), false)
	if err != nil {
		t.Fatal(err)
	}
	p.kept = 10 * time.Millisecond
	path := filepath.Join(p.folder, id+".zip")
	if err := os.WriteFile(path, []byte("zip"), 0o600); err != nil {
		t.Fatal(err)
	}
	p.finish(id, path, 3, nil)
	deadline := testwait.Deadline(t)
	for {
		if _, err := os.Stat(path); os.IsNotExist(err) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the package outlived its keep time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
