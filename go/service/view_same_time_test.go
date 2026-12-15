package service

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// Paging toward older rows returns every row that existed when the walk
// began once, though rows share a time stamp at each page edge and a row
// with that same stamp arrives during the walk.
func TestViewPagingKeepsRowsAtAPageEdge(t *testing.T) {
	app, _ := logstore.PrepareApplicationResource(filepath.Join(t.TempDir(), "app.exe"))
	policy := ApplicationHistoryPolicy{Fits: func(*identity.Peer, ApplicationHistoryQuery) bool { return true }, Check: func(_ context.Context, _ *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		allowed := make([]bool, len(q.Emitters))
		for i := range allowed {
			allowed[i] = true
		}
		return allowed, nil
	}}
	sink, ep, account := tieredSourceHost(t, policy)
	em := logstore.Emitter{Version: 1, Account: account, Program: app.Program, Key: app.CapturedFileKey}
	at := time.Now().Add(-time.Second)
	write := func(msg string, when time.Time) {
		t.Helper()
		if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(when), Level: logstore.LevelInfo, Msg: msg}, em); err != nil {
			t.Fatal(err)
		}
		sink.Flush()
	}
	var want []string
	for i := range 7 {
		msg := fmt.Sprint("same time ", i)
		write(msg, at)
		want = append(want, msg)
	}
	write("older", at.Add(-time.Millisecond))
	want = append(want, "older")
	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: at.Add(-time.Minute).UTC().Format(time.RFC3339Nano)}
	seen := map[string]int{}
	cursor := ""
	for page := 0; ; page++ {
		got, err := views.Read(selection, cursor, 2)
		if err != nil || got.Outcome != wire.ViewOutcomePage {
			t.Fatalf("page %d: %+v %v", page, got.Outcome, err)
		}
		for _, row := range got.Rows {
			seen[row.Record.Msg]++
		}
		if page == 0 {
			write("arrived during the walk", at)
		}
		if got.AtEnd {
			break
		}
		cursor = got.Next
	}
	for _, msg := range want {
		if seen[msg] != 1 {
			t.Errorf("row %q returned %d times: %v", msg, seen[msg], seen)
		}
	}
}
