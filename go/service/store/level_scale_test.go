package store

import (
	"log/slog"
	"testing"
)

// The store's Level names a level as slog does [LOG-R3, LOG-R4].
func TestLevelIsNamedAsSlogNamesIt(t *testing.T) {
	for n := -16; n <= 16; n++ {
		if got, want := Level(n).String(), slog.Level(n).String(); got != want {
			t.Fatalf("level %d is named %q here and %q in slog", n, got, want)
		}
	}
}

// Levels have to survive a language that does not have the same ones.
func TestLevelNamesBetweenLandmarks(t *testing.T) {
	for _, c := range []struct {
		l    Level
		want string
	}{
		{LevelInfo, "INFO"}, {LevelWarn, "WARN"}, {LevelError, "ERROR"}, {LevelDebug, "DEBUG"},
		{LevelError + 4, "ERROR+4"}, // Python CRITICAL has nowhere else to go
		{LevelInfo + 2, "INFO+2"},
	} {
		if got := c.l.String(); got != c.want {
			t.Errorf("Level(%d) = %q, want %q", c.l, got, c.want)
		}
	}
}
