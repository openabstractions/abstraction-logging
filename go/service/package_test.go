package service

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

func TestPackageHomeFolderBecomesTilde(t *testing.T) {
	home := "/home/fixture"
	in := "loaded /home/fixture/models/a.gguf and /home/fixture/b"
	want := "loaded ~/models/a.gguf and ~/b"
	if runtime.GOOS == "windows" {
		home = `C:\Users\Fixture`
		in = `loaded c:\users\fixture\models\a.gguf and C:/Users/Fixture/b`
		want = `loaded ~\models\a.gguf and ~/b`
	}
	if n, got := replaceFolder(in, home); n != 2 || got != want {
		t.Fatalf("replaceFolder = %d %q, want 2 %q", n, got, want)
	}
}

func TestPackageWindowIsAtMostSevenDays(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	window := func(since, until time.Time) bool {
		_, _, ok := packageWindow(wire.PackageRequest{Since: since.Format(time.RFC3339Nano), Until: until.Format(time.RFC3339Nano)})
		return ok
	}
	if !window(now.Add(-7*24*time.Hour), now) || window(now.Add(-7*24*time.Hour-time.Second), now) || window(now, now) || window(now, now.Add(-time.Hour)) {
		t.Fatal("window bounds")
	}
}

func TestPackageGapLimitMarksOnlyOmittedEntries(t *testing.T) {
	var build packageBuild
	for range packageGapsMax {
		build.gap("observed gap")
	}
	if len(build.gaps) != packageGapsMax || build.gaps[packageGapsMax-1] != "observed gap" {
		t.Fatalf("complete gap list: %q", build.gaps)
	}
	for range 2 {
		build.gap("another gap")
		if len(build.gaps) != packageGapsMax || build.gaps[packageGapsMax-1] != "more gaps are not listed" {
			t.Fatalf("truncated gap list: %q", build.gaps)
		}
		for i, gap := range build.gaps[:packageGapsMax-1] {
			if gap != "observed gap" {
				t.Fatalf("entry %d changed on overflow: %q", i, gap)
			}
		}
	}
}

// A character whose lower case has another length never shifts the match:
// the comparison folds ASCII alone (security review B2).
func TestPackageHomeFolderMatchKeepsByteOffsets(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("case folding applies on Windows")
	}
	home := `C:\Users\Fixture`
	for in, want := range map[string]string{
		"\u023a" + home + `\a`:            "\u023a~" + `\a`,
		"\u212a\u212a " + home + `\b.txt`: "\u212a\u212a ~" + `\b.txt`,
		`c:/users/FIXTURE/c`:              `~/c`,
	} {
		if n, got := replaceFolder(in, home); n != 1 || got != want {
			t.Errorf("replaceFolder(%q) = %d %q, want %q", in, n, got, want)
		}
	}
}

// The startup sweep removes the packager's own file names alone, and a known
// package keeps its files (LOG-K5).
func TestPackageSweepTouchesOnlyItsOwnNames(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "records.jsonl.packages")
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	own := strings.Repeat("ab", 16) + ".zip"
	part := strings.Repeat("cd", 16) + "-123.tmp"
	for _, name := range []string{own, part, "keep.txt", "x" + own} {
		if err := os.WriteFile(filepath.Join(folder, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	newPackager(folder)
	for name, want := range map[string]bool{own: false, part: false, "keep.txt": true, "x" + own: true} {
		_, err := os.Stat(filepath.Join(folder, name))
		if (err == nil) != want {
			t.Errorf("%s kept %v, want %v", name, err == nil, want)
		}
	}
	// A file in the folder's place is replaced by a plain folder.
	place := filepath.Join(t.TempDir(), "x.packages")
	if err := os.WriteFile(place, []byte("not a folder"), 0o600); err != nil {
		t.Fatal(err)
	}
	p := newPackager(place)
	if _, err := p.begin("account", filepath.Join(t.TempDir(), "a.exe"), false); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(place); err != nil || !info.IsDir() {
		t.Fatalf("folder %v %v", info, err)
	}
}

// At its kept bound a caller's oldest finished package makes room; the
// preparing bound still answers busy.
func TestPackageKeptBoundDropsTheOldestFinished(t *testing.T) {
	p := newPackager(filepath.Join(t.TempDir(), "p"))
	caller := filepath.Join(t.TempDir(), "a.exe")
	var first string
	for i := 0; i < packageKeptPerCaller; i++ {
		id, err := p.begin("account", caller, false)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = id
		}
		p.finish(id, "", 0, errors.New("fixture"))
		time.Sleep(2 * time.Millisecond)
	}
	if _, err := p.begin("account", caller, false); err != nil {
		t.Fatalf("a fifth package: %v", err)
	}
	p.mu.Lock()
	_, kept := p.packages[first]
	p.mu.Unlock()
	if kept {
		t.Fatal("the oldest finished package was kept")
	}
	if _, err := p.begin("account", caller, false); err != nil {
		t.Fatal(err)
	}
	if _, err := p.begin("account", caller, false); !errors.Is(err, errPackageBusy) {
		t.Fatalf("a third package in preparation: %v", err)
	}
}
