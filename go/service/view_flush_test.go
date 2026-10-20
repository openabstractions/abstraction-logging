package service

import (
	"errors"
	"testing"
	"time"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// failingFlush is the tiered store whose write of its queued batch fails.
type failingFlush struct {
	*logstore.FileSink
	err error
}

func (f failingFlush) Flush() error { return f.err }

// A queued batch that cannot be written before a scan names OA in the
// page's gaps, and the host's error hook gets the cause.
func TestViewNamesOAInGapsWhenTheQueuedBatchCannotBeWritten(t *testing.T) {
	injected := errors.New("injected: the log volume is full")
	logged := make(chan error, 8)
	sink, ep, account := tieredHost(t, appPermit(), func(h *Host) error {
		h.out = failingFlush{FileSink: h.out.(*logstore.FileSink), err: injected}
		h.OnError = func(err error) {
			select {
			case logged <- err:
			default:
			}
		}
		return nil
	})
	emitter := viewAppEmitter(t, account, "engine.exe")
	if err := sink.AdmitAttributed(logstore.Record{Schema: 1, Time: logstore.At(time.Now()), Level: logstore.LevelWarn, Msg: "queued warning"}, emitter); err != nil {
		t.Fatal(err)
	}
	views := wire.NewViewReaderClient(frameClient(ep))
	selection := wire.ViewSelection{Programs: []string{}, Sources: []string{}, IncludeOA: true, Since: time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano)}
	page, err := views.Read(selection, "", 64)
	if err != nil || page.Outcome != wire.ViewOutcomePage {
		t.Fatalf("Read %+v %v", page, err)
	}
	named := false
	for _, gap := range page.Gaps {
		named = named || gap == "oa"
	}
	if !named {
		t.Fatalf("a failed write of the queued batch left OA out of gaps: %v", page.Gaps)
	}
	for {
		select {
		case err := <-logged:
			if errors.Is(err, injected) {
				return
			}
		default:
			t.Fatal("the host's error hook never got the failed write")
		}
	}
}
