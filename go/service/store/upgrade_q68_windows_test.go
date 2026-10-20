//go:build windows && q68_log_upgrade

package store

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

const q68LogPath = "store/events.jsonl"
const q68MaxFixtureFile = 8 << 20

type q68File struct {
	Path   string    `json:"path"`
	Bytes  int64     `json:"bytes"`
	SHA256 string    `json:"sha256"`
	MTime  time.Time `json:"mtime"`
}

type q68Row struct {
	Position int64           `json:"position"`
	Record   json.RawMessage `json:"record"`
	StoredAt string          `json:"stored_at"`
	Emitter  *Emitter        `json:"emitter"`
}

type q68Manifest struct {
	Version   string    `json:"version"`
	Commit    string    `json:"commit"`
	GoVersion string    `json:"go_version"`
	LogPath   string    `json:"log_path"`
	Cursor    string    `json:"cursor"`
	Files     []q68File `json:"files"`
	Rows      []q68Row  `json:"rows"`
}

type q68Part struct {
	old   q68File
	name  string
	base  int64
	plain []byte
	gzip  bool
	index bool
}

type q68SavedRow struct {
	before, after int64
	record        wire.Record
	emitter       *Emitter
	stamp         time.Time
}

func TestLogUpgradeFromProducedStoresQ68(t *testing.T) {
	input := os.Getenv("OA_Q68_LOG_UPGRADE_ROOT")
	if !filepath.IsAbs(input) {
		t.Fatal("OA_Q68_LOG_UPGRADE_ROOT must be the absolute path of the produced upgrade evidence")
	}
	for _, entry := range []struct{ folder, version, commit string }{
		{"0.8.1", "0.8.1", "fecc3256e40a1a885e38cafecc564ca216c3eda3"},
		{"preview2", "0.9.0-preview.20261130.2", "405b956601036bb223f92450db83ef1067fa7898"},
	} {
		t.Run(entry.version, func(t *testing.T) {
			original, err := os.OpenRoot(filepath.Join(input, entry.folder))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = original.Close() })
			data := q68ReadRegular(t, original, "manifest.json")
			var manifest q68Manifest
			if err := json.Unmarshal(data, &manifest); err != nil || manifest.Version != entry.version ||
				manifest.Commit != entry.commit || !strings.HasPrefix(manifest.GoVersion, "go1.") ||
				manifest.LogPath != q68LogPath || manifest.Cursor == "" || len(manifest.Files) == 0 || len(manifest.Rows) == 0 {
				t.Fatalf("missing or conflicting historical writer receipt for %s: %v", entry.version, err)
			}
			files := q68VerifyStore(t, original, manifest.Files)
			if _, present := files[q68LogPath+".history/writer.lock"]; !present {
				t.Fatal("historical writer receipt lacks its lock file")
			}
			t.Cleanup(func() {
				if got := q68ReadRegular(t, original, "manifest.json"); !bytes.Equal(got, data) {
					t.Error("the original writer manifest changed")
				}
				q68VerifyStore(t, original, manifest.Files)
			})
			parts, rows := q68ReadProducedHistory(t, manifest, files)
			q68ProveUseAndRestart(t, manifest, parts, rows, files)
			t.Run("age", func(t *testing.T) { q68ProveAge(t, manifest.Files, files, parts) })
			t.Run("oldest_first_size", func(t *testing.T) { q68ProveSize(t, manifest.Files, files, parts) })
		})
	}
}

func q68ReadRegular(t *testing.T, root *os.Root, name string) []byte {
	t.Helper()
	info, err := root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() > q68MaxFixtureFile {
		t.Fatalf("required small ordinary input %s: %v", name, err)
	}
	b, err := root.ReadFile(name)
	if err != nil || int64(len(b)) != info.Size() {
		t.Fatalf("read %s: %v", name, err)
	}
	return b
}

func q68VerifyStore(t *testing.T, root *os.Root, list []q68File) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte, len(list))
	for _, item := range list {
		_, duplicate := files[item.Path]
		if duplicate || !fs.ValidPath(item.Path) || strings.Contains(item.Path, `\`) ||
			(item.Path != q68LogPath && (!strings.HasPrefix(item.Path, q68LogPath+".history/") || strings.Count(item.Path, "/") != 2)) {
			t.Fatalf("unexpected historical file path %q", item.Path)
		}
		files[item.Path] = q68VerifyFile(t, root, item.Path, item)
	}
	err := fs.WalkDir(root.FS(), "store", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "store" && path != q68LogPath+".history" {
				t.Fatalf("unlisted directory %s", path)
			}
		} else if _, listed := files[path]; !listed {
			t.Fatalf("unlisted historical artifact %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func q68VerifyFile(t *testing.T, root *os.Root, name string, item q68File) []byte {
	t.Helper()
	b := q68ReadRegular(t, root, name)
	info, err := root.Lstat(name)
	digest := sha256.Sum256(b)
	if err != nil || item.Bytes != int64(len(b)) || item.SHA256 != hex.EncodeToString(digest[:]) || !info.ModTime().Equal(item.MTime) {
		t.Fatalf("%s differs from the old writer's bytes, digest or write time: %v", name, err)
	}
	return b
}

func q68Copy(t *testing.T, list []q68File, files map[string][]byte) (*os.Root, string) {
	t.Helper()
	dir := t.TempDir()
	for _, item := range list {
		name := filepath.Join(dir, filepath.FromSlash(item.Path))
		if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, files[item.Path], 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(name, item.MTime, item.MTime); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	q68VerifyStore(t, root, list)
	return root, filepath.Join(dir, filepath.FromSlash(q68LogPath))
}

func q68GzipMembers(t *testing.T, file []byte) (plain []byte, members int) {
	t.Helper()
	in := bytes.NewReader(file)
	for in.Len() > 0 {
		z, err := gzip.NewReader(in)
		if err != nil {
			t.Fatal(err)
		}
		z.Multistream(false)
		decoded, err := io.ReadAll(io.LimitReader(z, int64(q68MaxFixtureFile-len(plain))+1))
		if err := errors.Join(err, z.Close()); err != nil || len(plain)+len(decoded) > q68MaxFixtureFile {
			t.Fatalf("invalid or oversized produced gzip data: %v", err)
		}
		plain = append(plain, decoded...)
		members++
	}
	return plain, members
}

func q68ReadProducedHistory(t *testing.T, manifest q68Manifest, files map[string][]byte) ([]q68Part, []q68SavedRow) {
	t.Helper()
	var parts []q68Part
	var active *q68File
	indexes := make(map[int64]bool)
	for _, item := range manifest.Files {
		if item.Path == q68LogPath {
			copy := item
			active = &copy
			continue
		}
		name := filepath.Base(item.Path)
		if base, ok := logIndexBase(name); ok {
			indexes[base] = true
		} else if base, ok := gzSegmentBase(name); ok {
			parts = append(parts, q68Part{old: item, name: item.Path, base: base, gzip: true})
		} else if base, ok := segmentBase(name); ok {
			parts = append(parts, q68Part{old: item, name: item.Path, base: base, plain: files[item.Path]})
		} else if name != "writer.lock" {
			t.Fatalf("unrecognized historical artifact %s", name)
		}
	}
	slices.SortFunc(parts, func(a, b q68Part) int {
		if a.base < b.base {
			return -1
		}
		if a.base > b.base {
			return 1
		}
		return 0
	})
	plainCount, sealed, unsealed, members, multi := 0, 0, 0, 0, false
	var end int64
	for i := range parts {
		part := &parts[i]
		if part.gzip {
			var count int
			part.plain, count = q68GzipMembers(t, files[part.name])
			multi = multi || count > 1
			members += count
			part.index = indexes[part.base]
			if part.index {
				sealed++
			} else {
				unsealed++
				if i != len(parts)-1 {
					t.Fatal("the unsealed historical gzip segment is not the newest")
				}
			}
		} else {
			plainCount++
		}
		if part.base != end || len(part.plain) == 0 {
			t.Fatalf("historical file %s has missing positions or no rows", part.name)
		}
		end += int64(len(part.plain))
	}
	if manifest.Version == "0.8.1" {
		if active == nil || active.Bytes == 0 || plainCount == 0 || members != 0 || len(indexes) != 0 {
			t.Fatal("0.8.1 producer needs completed plain history and a nonempty plain active file")
		}
		parts = append(parts, q68Part{old: *active, name: fmt.Sprintf("%s.history/%020d.jsonl", q68LogPath, end), base: end, plain: files[active.Path]})
	} else if active != nil || plainCount != 0 || sealed == 0 || len(indexes) != sealed || unsealed != 1 || !multi {
		t.Fatal("preview .2 producer needs sealed and unsealed gzip history with an actual multi-member segment")
	}
	rows := q68PartRows(t, parts)
	if len(rows) != len(manifest.Rows) || q68Position(t, manifest.Cursor) != rows[len(rows)-1].after {
		t.Fatalf("old scan and the closed store disagree about the saved rows or end: %d / %d", len(manifest.Rows), len(rows))
	}
	var attributed int
	messages := make(map[string]bool, len(rows))
	for i, old := range manifest.Rows {
		row := rows[i]
		record, err := wire.Decode(old.Record)
		if err != nil || row.before != old.Position || !bytes.Equal(wire.Encode(&row.record), wire.Encode(record)) ||
			!reflect.DeepEqual(row.emitter, old.Emitter) {
			t.Fatalf("the old scan and physical row %d disagree: %v", i, err)
		}
		if record.Msg == "" || messages[record.Msg] || record.Level < int64(LevelWarn) {
			t.Fatalf("the old writer row %d lacks a distinct warning or higher message", i)
		}
		messages[record.Msg] = true
		if old.StoredAt != "" {
			stamp, err := time.Parse(time.RFC3339Nano, old.StoredAt)
			if err != nil || !row.stamp.Equal(stamp) {
				t.Fatalf("the old stored stamp for row %d disagrees: %v", i, err)
			}
		}
		if row.emitter != nil {
			attributed++
		}
	}
	if manifest.Version != "0.8.1" && (attributed == 0 || attributed == len(rows)) {
		t.Fatal("preview .2 fixture needs both attributed app rows and direct rows")
	}
	t.Logf("old store %s (%s, %s): %d rows, %d plain completed, plain active=%t, %d sealed gzip, %d unsealed gzip, %d members, %d indexes",
		manifest.Version, manifest.Commit, manifest.GoVersion, len(rows), plainCount, active != nil, sealed, unsealed, members, len(indexes))
	return parts, rows
}

func q68PartRows(t *testing.T, parts []q68Part) []q68SavedRow {
	t.Helper()
	var rows []q68SavedRow
	for _, part := range parts {
		remaining, at := part.plain, part.base
		for len(remaining) > 0 {
			line, rest, found := bytes.Cut(remaining, []byte{'\n'})
			if !found {
				t.Fatalf("produced archive %s has an incomplete row", part.name)
			}
			record, emitter, invalid, err := decodeStoredRow(line, true)
			if err != nil || invalid {
				t.Fatalf("invalid stored row in %s: %v", part.name, err)
			}
			after := at + int64(len(line)+1)
			stamp, _ := storedAt(line)
			rows = append(rows, q68SavedRow{before: at, after: after, record: record, emitter: emitter, stamp: stamp})
			remaining, at = rest, after
		}
	}
	return rows
}

func q68Position(t *testing.T, cursor string) int64 {
	t.Helper()
	epoch, position, found := strings.Cut(cursor, ":")
	n, err := strconv.ParseInt(position, 10, 64)
	if !found || epoch == "" || err != nil || n < 0 || position != strconv.FormatInt(n, 10) {
		t.Fatalf("invalid native log cursor %q", cursor)
	}
	return n
}

func q68Open(t *testing.T, path string, limits ResolvedLogsRetention, clock *tierClock) *FileSink {
	t.Helper()
	s, err := OpenTieredFileSink(path, limits, TierPolicy{Now: clock.Now, BatchInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func q68Close(t *testing.T, s *FileSink) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func q68MatchRows(t *testing.T, s *FileSink, rows []q68SavedRow, allowGaps bool) string {
	t.Helper()
	i, cursor := 0, ""
	for scans := 0; scans <= 2*len(rows)+2; scans++ {
		p := scanGapHistory(t, s, cursor)
		if p.Outcome == wire.PageOutcomeGap && allowGaps && p.SkipTo != "" && len(p.Rows) == 0 && !p.AtEnd {
			if cursor == "" || q68Position(t, p.SkipTo) <= q68Position(t, cursor) ||
				i < len(rows) && q68Position(t, p.SkipTo) != rows[i].before {
				t.Fatalf("limit left an unexpected physical gap at row %d", i)
			}
			cursor = p.SkipTo
			continue
		}
		if p.Outcome != wire.PageOutcomePage || !allowGaps && p.KnownGap {
			t.Fatalf("upgraded scan stopped at row %d: %s, known gap=%t", i, p.Outcome, p.KnownGap)
		}
		for _, got := range p.Rows {
			if i >= len(rows) {
				t.Fatalf("upgraded scan contains an extra row at %s", got.Before)
			}
			want := rows[i]
			if q68Position(t, got.Before) != want.before || want.after != 0 && q68Position(t, got.After) != want.after ||
				!bytes.Equal(wire.Encode(&got.Record), wire.Encode(&want.record)) || got.InvalidEmitter || !reflect.DeepEqual(got.Emitter, want.emitter) {
				t.Fatalf("position, record or emitter disagrees for upgraded row %d", i)
			}
			i++
		}
		if p.AtEnd {
			if i != len(rows) {
				t.Fatalf("upgraded scan returned %d of %d required rows", i, len(rows))
			}
			return p.Next
		}
		if p.Next == cursor || len(p.Rows) == 0 {
			t.Fatal("upgraded scan failed to advance")
		}
		cursor = p.Next
	}
	t.Fatal("upgraded scan exceeded the expected number of continuations")
	return ""
}

func q68VerifyPreservedParts(t *testing.T, root *os.Root, parts []q68Part, files map[string][]byte, expectRemoved bool) {
	t.Helper()
	for _, part := range parts {
		q68VerifyFile(t, root, part.name, part.old)
		if !part.gzip {
			continue
		}
		name := q68LogPath + ".history/" + indexName(part.base)
		raw := q68ReadRegular(t, root, name)
		var index segmentIndex
		want := buildIndex(part.plain, part.old.Bytes, part.old.MTime)
		if err := json.Unmarshal(raw, &index); err != nil || index.Version != want.Version || index.Raw != want.Raw ||
			index.Disk != want.Disk || !reflect.DeepEqual(index.Apps, want.Apps) || !part.index && index.Day != want.Day {
			t.Fatalf("upgraded index %s does not describe the original segment: %v", name, err)
		}
		if part.index && !bytes.Equal(raw, files[name]) {
			t.Fatalf("existing index %s changed", name)
		}
	}
	if expectRemoved {
		if _, err := root.Lstat(q68LogPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the migrated plain active name was not removed: %v", err)
		}
	}
}

func q68VerifyUsage(t *testing.T, root *os.Root, s *FileSink, limits ResolvedLogsRetention) {
	t.Helper()
	const history = q68LogPath + ".history"
	archive, err := root.OpenRoot(history)
	if err != nil {
		t.Fatalf("open history for physical usage: %v", err)
	}
	defer archive.Close()
	archiveInfo, err := archive.Lstat(".")
	if err != nil {
		t.Fatalf("stat held history directory: %v", err)
	}
	isOrdinary := func(info fs.FileInfo, mode fs.FileMode) bool {
		attributes, ok := info.Sys().(*syscall.Win32FileAttributeData)
		return ok && info.Mode().Type() == mode && attributes.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT == 0
	}
	observe := func() []fs.FileInfo {
		t.Helper()
		named, err := root.Lstat(history)
		if err != nil || !isOrdinary(named, fs.ModeDir) || !os.SameFile(archiveInfo, named) {
			t.Fatalf("named history is missing, linked, or changed: %v", err)
		}
		entries, err := fs.ReadDir(archive.FS(), ".")
		if err != nil {
			t.Fatalf("list history for physical usage: %v", err)
		}
		var files []fs.FileInfo
		for _, entry := range entries {
			name := entry.Name()
			_, gz := gzSegmentBase(name)
			_, plain := segmentBase(name)
			if !gz && !plain {
				continue
			}
			listed, err := entry.Info()
			if err != nil || !isOrdinary(listed, 0) {
				t.Fatalf("could not identify regular history file %q in listing: %v", name, err)
			}
			// An open Windows file can have a stale size in its directory entry.
			info, err := archive.Lstat(name)
			if err != nil || !isOrdinary(info, 0) || info.Name() != name || !os.SameFile(listed, info) {
				t.Fatalf("listed history file %q is missing, linked, or changed: %v", name, err)
			}
			files = append(files, info)
		}
		return files
	}
	before := observe()
	var bytes int64
	for _, info := range before {
		bytes += info.Size()
	}
	var retentionMS *int64
	if limits.MaxRetention != nil {
		ms := limits.MaxRetention.Milliseconds()
		retentionMS = &ms
	}
	usage, err := s.Usage()
	after := observe()
	if len(after) != len(before) {
		t.Fatalf("history file count changed during Usage: before=%d after=%d", len(before), len(after))
	}
	for i, old := range before {
		current := after[i]
		if old.Name() != current.Name() || !os.SameFile(old, current) || old.Mode() != current.Mode() ||
			old.Size() != current.Size() || !old.ModTime().Equal(current.ModTime()) {
			t.Fatalf("history file observation changed during Usage: before=%q size=%d after=%q size=%d",
				old.Name(), old.Size(), current.Name(), current.Size())
		}
	}
	if err != nil || usage.Outcome != wire.HistoryUsageOutcomeAvailable || usage.Usage == nil || usage.Usage.RetainedBytes != bytes ||
		!reflect.DeepEqual(usage.Usage.MaxUse, limits.MaxUse) || !reflect.DeepEqual(usage.Usage.MaxRetentionMs, retentionMS) {
		var gotBytes, gotMaxUse, gotRetentionMS *int64
		if got := usage.Usage; got != nil {
			gotBytes, gotMaxUse, gotRetentionMS = &got.RetainedBytes, got.MaxUse, got.MaxRetentionMs
		}
		for _, info := range before {
			t.Logf("history file %q bytes=%d", info.Name(), info.Size())
		}
		t.Fatalf("physical use or policy does not match the upgrade: outcome=%v error=%v retained_bytes got=%s want=%d max_use got=%s want=%s max_retention_ms got=%s want=%s",
			usage.Outcome, err, q68OptionalInt(gotBytes), bytes, q68OptionalInt(gotMaxUse), q68OptionalInt(limits.MaxUse),
			q68OptionalInt(gotRetentionMS), q68OptionalInt(retentionMS))
	}
}

func q68OptionalInt(value *int64) string {
	if value == nil {
		return "nil"
	}
	return strconv.FormatInt(*value, 10)
}

func q68ClockAfter(parts []q68Part) *tierClock {
	var latest time.Time
	for _, part := range parts {
		if part.old.MTime.After(latest) {
			latest = part.old.MTime
		}
	}
	return &tierClock{now: latest.Add(time.Second)}
}

func q68ProveUseAndRestart(t *testing.T, manifest q68Manifest, parts []q68Part, rows []q68SavedRow, files map[string][]byte) {
	t.Helper()
	root, path := q68Copy(t, manifest.Files, files)
	clock := q68ClockAfter(parts)
	maxUse, maxAge := int64(q68MaxFixtureFile), 24*time.Hour
	limits := ResolvedLogsRetention{MaxUse: &maxUse, MaxRetention: &maxAge}
	s := q68Open(t, path, limits, clock)
	end := q68MatchRows(t, s, rows, false)
	if end == manifest.Cursor || q68Position(t, end) != q68Position(t, manifest.Cursor) {
		t.Fatal("the new store did not keep the old end in a fresh cursor")
	}
	oldPage, err := s.Read(manifest.Cursor, 64, 65536)
	if err != nil || oldPage.Outcome != wire.PageOutcomeGap || oldPage.Next != manifest.Cursor || len(oldPage.Records) != 0 || oldPage.AtEnd {
		t.Fatalf("old version's cursor was accepted or advanced: %+v, %v", oldPage, err)
	}
	q68VerifyPreservedParts(t, root, parts, files, manifest.Version == "0.8.1")
	q68VerifyOldIndexes(t, root, manifest.Files)
	q68VerifyUsage(t, root, s, limits)
	newRow := Record{Schema: 1, Level: LevelWarn, Time: At(clock.Now()), Msg: "Q68 row written by the receiving store"}
	if err := s.Write(newRow); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	encoded, err := newRow.Encode()
	if err != nil {
		t.Fatal(err)
	}
	record, err := wire.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	all := append(slices.Clone(rows), q68SavedRow{before: q68Position(t, end), record: *record})
	newEnd := q68MatchRows(t, s, all, false)
	all[len(all)-1].after = q68Position(t, newEnd)
	q68VerifyUsage(t, root, s, limits)
	q68Close(t, s)
	s = q68Open(t, path, limits, clock)
	if end := q68MatchRows(t, s, all, false); end == newEnd || q68Position(t, end) != q68Position(t, newEnd) {
		t.Fatal("reopening reused the previous epoch or changed the final position")
	}
	q68VerifyPreservedParts(t, root, parts, files, manifest.Version == "0.8.1")
	q68VerifyOldIndexes(t, root, manifest.Files)
	q68VerifyUsage(t, root, s, limits)
}

func q68VerifyOldIndexes(t *testing.T, root *os.Root, files []q68File) {
	t.Helper()
	for _, item := range files {
		if _, ok := logIndexBase(filepath.Base(item.Path)); ok {
			q68VerifyFile(t, root, item.Path, item)
		}
	}
}

func q68ProveAge(t *testing.T, list []q68File, files map[string][]byte, parts []q68Part) {
	t.Helper()
	root, path := q68Copy(t, list, files)
	oldest := parts[0].old.MTime
	for _, part := range parts[1:] {
		if part.old.MTime.Before(oldest) {
			oldest = part.old.MTime
		}
	}
	age := time.Hour
	clock := &tierClock{now: oldest.Add(age - time.Nanosecond)}
	limits := ResolvedLogsRetention{MaxRetention: &age}
	s := q68Open(t, path, limits, clock)
	q68MatchRows(t, s, q68PartRows(t, parts), false)
	clock.Add(time.Nanosecond)
	if err := s.Collect(); err != nil {
		t.Fatal(err)
	}
	var survivors []q68Part
	for _, part := range parts {
		if part.old.MTime.Equal(oldest) {
			if _, err := root.Lstat(part.name); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s did not expire at its original write-time boundary: %v", part.name, err)
			}
		} else {
			q68VerifyFile(t, root, part.name, part.old)
			survivors = append(survivors, part)
		}
	}
	q68CheckLimitRestart(t, root, path, s, clock, limits, survivors)
}

func q68ProveSize(t *testing.T, list []q68File, files map[string][]byte, parts []q68Part) {
	t.Helper()
	root, path := q68Copy(t, list, files)
	clock := q68ClockAfter(parts)
	var maxUse int64
	for _, part := range parts[1:] {
		maxUse += part.old.Bytes
	}
	if maxUse <= 0 {
		t.Fatal("the old writer did not produce enough files for a size test")
	}
	limits := ResolvedLogsRetention{MaxUse: &maxUse}
	s := q68Open(t, path, limits, clock)
	if _, err := root.Lstat(parts[0].name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the oldest completed file stayed above the size limit: %v", err)
	}
	for _, part := range parts[1:] {
		q68VerifyFile(t, root, part.name, part.old)
	}
	q68CheckLimitRestart(t, root, path, s, clock, limits, parts[1:])
}

func q68CheckLimitRestart(t *testing.T, root *os.Root, path string, s *FileSink, clock *tierClock, limits ResolvedLogsRetention, survivors []q68Part) {
	t.Helper()
	rows := q68PartRows(t, survivors)
	q68MatchRows(t, s, rows, true)
	q68VerifyUsage(t, root, s, limits)
	q68Close(t, s)
	s = q68Open(t, path, limits, clock)
	q68MatchRows(t, s, rows, true)
	q68VerifyUsage(t, root, s, limits)
}
