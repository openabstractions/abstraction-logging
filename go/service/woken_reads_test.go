package service

import (
	"context"
	"fmt"
	"net"
	"os"
	"runtime/metrics"
	"sync/atomic"
	"testing"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	watch "github.com/openabstractions/abstraction-watch/go"
)

func processCPU() time.Duration {
	s := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(s)
	return time.Duration((s[0].Value.Float64() - s[1].Value.Float64()) * float64(time.Second))
}

// One app holds 3,072 application history observations, each on its own
// connection, through generated dispatch. One written record wakes them all;
// their reads and rechecks run under the host's places, never more at once
// than it has, and every observation answers.
func TestWokenReadsRunUnderPlaces(t *testing.T) {
	// Three quarters of the app's room of 4,096 waits: a connection on its
	// way to its wait is charged to the app too.
	const waits = 3072
	var most, placeless atomic.Int64
	var h *Host
	var woken atomic.Bool
	policy := appPermit()
	permit := policy.Check
	policy.Check = func(ctx context.Context, p *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if woken.Load() {
			held := int64(len(h.calls))
			if held == 0 {
				placeless.Add(1)
			}
			for m := most.Load(); held > m && !most.CompareAndSwap(m, held); m = most.Load() {
			}
		}
		return permit(ctx, p, q)
	}
	sink, ep, host, account := applicationTestHostAt(t, policy)
	h = host
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	target := wire.ApplicationLogTarget{Selection: wire.ApplicationLogSelectionAllApps}
	// The app's first read is on a connection of its own, which closes, so
	// no open channel takes a share of its room.
	oneShot := func(dialing chan struct{}) listen.FrameClient {
		return listen.FrameClient{Endpoint: ep, MaxFrame: 2 << 20,
			Dialer: func(context.Context, string) (net.Conn, error) {
				dialing <- struct{}{}
				defer func() { <-dialing }()
				return listen.Dial(ep)
			}}
	}
	// The app dials a few connections at a time; thousands of dials at once
	// only spin on the pipe while its listener makes the next instance.
	dialing := make(chan struct{}, 16)
	first, err := wire.NewApplicationHistoryObserverClient(oneShot(dialing)).WithContext(ctx).Observe(target, "", 1, 512, 0)
	if err != nil {
		t.Fatal(err)
	}
	answered := make(chan error, waits)
	for range waits {
		c := oneShot(dialing)
		go func() {
			page, e := wire.NewApplicationHistoryObserverClient(c).WithContext(ctx).Observe(target, first.Next, 1, 512, 30000)
			// A wait that ran its whole 30 s while a busy PC dialed the
			// others answers an empty page; the app asks again, as a client
			// does.
			for e == nil && page.Outcome == wire.HistoryPageOutcomePage && len(page.Records) == 0 && ctx.Err() == nil {
				page, e = wire.NewApplicationHistoryObserverClient(c).WithContext(ctx).Observe(target, first.Next, 1, 512, 30000)
			}
			if e == nil && len(page.Records) != 1 {
				e = fmt.Errorf("observation answered %v with %d records", page.Outcome, len(page.Records))
			}
			answered <- e
		}()
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for gateOf(h).Charged() != waits {
		select {
		case e := <-answered:
			t.Fatalf("an observation ended with %d of %d waiting: %v", gateOf(h).Charged(), waits, e)
		case <-ctx.Done():
			t.Fatalf("%d of %d waits", gateOf(h).Charged(), waits)
		case <-tick.C:
		}
	}
	if held, _ := watch.Waits(); held != 0 {
		t.Fatalf("charged observations hold %d gate slots", held)
	}
	woken.Store(true)
	before, start := processCPU(), time.Now()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	appWrite(t, sink, account, program, "one record")
	for range waits {
		if e := <-answered; e != nil {
			t.Fatal(e)
		}
	}
	t.Logf("one record woke %d observations: %v CPU over %v, at most %d places held", waits, processCPU()-before, time.Since(start), most.Load())
	if n := placeless.Load(); n != 0 {
		t.Fatalf("%d woken rechecks ran with no place held", n)
	}
}
