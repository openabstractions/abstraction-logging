package logging

import (
	"context"
	"log/slog"
	"testing"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
)

// The definition's levels are slog's: the same landmarks, and a level between
// two keeps its distance from the lower one both ways [LOG-R3, LOG-R4]. This
// fails if either scale changes.
func TestLevelScaleIsSlogLevel(t *testing.T) {
	for _, pair := range []struct {
		ours   int64
		theirs slog.Level
	}{{wire.LevelDebug, slog.LevelDebug}, {wire.LevelInfo, slog.LevelInfo}, {wire.LevelWarn, slog.LevelWarn}, {wire.LevelError, slog.LevelError}} {
		if pair.ours != int64(pair.theirs) {
			t.Fatalf("landmark %v is %d here and %d in slog", pair.theirs, pair.ours, int(pair.theirs))
		}
	}
	if wire.LevelDebug != -4 || wire.LevelInfo != 0 || wire.LevelWarn != 4 || wire.LevelError != 8 {
		t.Fatal("the contract's landmarks moved: debug -4, info 0, warn 4, error 8")
	}
	for n := -16; n <= 16; n++ {
		if got := levelOf(slog.Level(n)); got != int64(n) {
			t.Fatalf("slog level %d writes level %d", n, got)
		}
		if got := slogLevelOf(int64(n)); got != slog.Level(n) {
			t.Fatalf("level %d reads as slog level %d", n, got)
		}
	}
	h := NewHandler(discardSink{}, &Options{Level: slog.LevelWarn})
	for n := -16; n <= 16; n++ {
		if got, want := h.Enabled(context.Background(), slog.Level(n)), n >= int(slog.LevelWarn); got != want {
			t.Fatalf("Enabled(%d) = %v at minimum WARN", n, got)
		}
	}
}
