package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	watch "github.com/openabstractions/abstraction-watch/go"
	cursorcodec "github.com/openabstractions/abstraction-watch/go/cursor"

	identity "github.com/openabstractions/abstraction-identity"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// The unified view, abstraction.logging/view@1 (LOG-V1 to LOG-V4; architect
// ruling C3 of 2026-11-23 and decisions/RULING-2026-11-23-logging-package-view.md,
// section 4). The service merges the OA records a reader may read with the
// native sources it may read into one time-ordered page.

const (
	// viewCursorProfile binds a view cursor's seal to view@1.
	viewCursorProfile = "abstraction.logging/view@1"
	maxViewCursor     = 32 << 10
	// viewFrameBytes is one default IPC frame; a page's rows fit what its
	// cursors, refusals and gaps leave of it.
	viewFrameBytes = 1 << 20
	// viewProgramBytes bounds ViewRow.program on the wire.
	viewProgramBytes = 1024
	// viewReplyMargin is kept from the call's deadline for the reply.
	viewReplyMargin = 2 * time.Second
	// viewPoll is how often a waiting Observe reads the native sources.
	viewPoll = 250 * time.Millisecond
	// viewWaitMax bounds Observe's wait.
	viewWaitMax = 30 * time.Second
	// viewFirstSpan is the first stretch before the boundary a Read scans;
	// it widens fourfold until the page fills or since is reached.
	viewFirstSpan = 5 * time.Minute
)

// viewScanMax bounds the OA records one Read examines. A variable so a test
// can lower it.
var viewScanMax = 200000

// viewCursor is the sealed state of a view cursor. Read continues toward
// older rows from Boundary, past Skip rows of each source at that instant.
// Observe continues after the ring position, and after each native source's
// own cursor.
type viewCursor struct {
	Version  int               `json:"v"`
	Account  string            `json:"a"`
	Caller   string            `json:"c"`
	Digest   string            `json:"d"`
	Mode     string            `json:"m"`
	Boundary string            `json:"b,omitempty"`
	Skip     map[string]int    `json:"s,omitempty"`
	Ring     string            `json:"r,omitempty"`
	Seq      uint64            `json:"q,omitempty"`
	Native   map[string]string `json:"n,omitempty"`
}

type viewReceiver struct{ *receiver }

// viewRequest is one call's selection and its current decisions.
type viewRequest struct {
	*receiver
	peer            *identity.Peer
	account, caller string
	boxed           bool
	selection       wire.ViewSelection
	since, until    time.Time
	text            string
	deadline        time.Time

	// Decided from rights alone by decide, again on every page and wait.
	person  bool
	targets []wire.ApplicationLogResource
	sources []string
	refused []string
	gaps    []string
	decided map[string]bool
	// image is imagePeer's answer for this decision round: 0 not yet
	// decided, 1 admitted, -1 refused.
	image int8
}

// viewRow is a row with its parsed instant.
type viewRow struct {
	row wire.ViewRow
	at  time.Time
}

var errViewUnavailable = errors.New("logging service: a view decision is unavailable")

func (r viewReceiver) Read(selection wire.ViewSelection, cursor string, maxRows int64) (wire.ViewPage, error) {
	v, page, err := r.begin(selection, maxRows)
	if err != nil || page.Outcome != wire.ViewOutcomePage {
		return page, err
	}
	state := viewCursor{Version: 1, Account: v.account, Caller: v.caller, Digest: v.digest(), Mode: "read"}
	if cursor != "" {
		opened, sealed := r.openView(cursor)
		switch {
		case !sealed:
			// A cursor of an earlier runtime fails open: the read starts at
			// until again (LOG-V4).
			v.lost()
		case opened.Account != v.account || opened.Caller != v.caller || opened.Digest != state.Digest || opened.Mode != "read":
			return invalidView(), nil
		default:
			state = opened
		}
	}
	boundary := v.until
	if state.Boundary != "" {
		if at, err := time.Parse(time.RFC3339Nano, state.Boundary); err == nil && at.Before(boundary) {
			boundary = at
		}
	}
	rows, more := v.older(boundary, state.Skip, int(maxRows))
	next := state
	if len(rows) > 0 {
		last := rows[len(rows)-1].at
		if state.Boundary == "" || !last.Equal(boundary) {
			next.Skip = map[string]int{}
		} else {
			next.Skip = copySkip(state.Skip)
		}
		next.Boundary = last.UTC().Format(time.RFC3339Nano)
		for _, row := range rows {
			if row.at.Equal(last) {
				next.Skip[row.row.Source]++
			}
		}
	}
	page = wire.ViewPage{Outcome: wire.ViewOutcomePage, Rows: plainRows(rows), AtEnd: !more, Gaps: nonNilStrings(v.gaps), Refused: nonNilStrings(v.refused)}
	if page.Next, err = r.sealView(next); err != nil {
		return unavailableView(), nil
	}
	if page.Follow, err = r.sealView(v.end()); err != nil {
		return unavailableView(), nil
	}
	return page, nil
}

func (r viewReceiver) Observe(selection wire.ViewSelection, cursor string, maxRows, waitMS int64) (wire.ViewPage, error) {
	if waitMS < 0 || time.Duration(waitMS)*time.Millisecond > viewWaitMax {
		return invalidView(), nil
	}
	v, page, err := r.begin(selection, maxRows)
	if err != nil || page.Outcome != wire.ViewOutcomePage {
		return page, err
	}
	var state viewCursor
	if cursor == "" {
		state = v.end()
	} else {
		opened, sealed := r.openView(cursor)
		switch {
		case !sealed:
			// A cursor of an earlier runtime fails open: following starts at
			// the current end (LOG-V4).
			v.lost()
			state = v.end()
		case opened.Account != v.account || opened.Caller != v.caller || opened.Digest != v.digest() || opened.Mode != "follow":
			return invalidView(), nil
		default:
			state = opened
		}
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	if waitMS > 0 && r.call != nil {
		ctx = r.call.WaitContext()
	}
	waitUntil := time.Now().Add(time.Duration(waitMS) * time.Millisecond)
	if waitUntil.After(v.deadline) {
		waitUntil = v.deadline
	}
	var rows []viewRow
	more := false
	var gate *watch.Gate
	if memory, ok := v.out.(memoryHistoryProvider); ok && memory.MemoryAvailable() {
		gate = memory.MemoryGate()
	}
	// read decides the selection's rights again and reads once after the
	// cursor (ruling 2026-11-23, section 4). A batch that admitted nothing
	// while more remains is read on at once.
	failed := false
	read := func() (bool, error) {
		if err := v.decide(ctx); err != nil {
			failed = true
			return true, nil
		}
		for i := 0; i < 16; i++ {
			rows, state, more = v.newer(ctx, state, int(maxRows))
			if len(rows) > 0 || !more {
				break
			}
		}
		return len(rows) > 0, nil
	}
	// recheck proves the same caller after every read, as reader@2 does.
	recheck := func() error {
		_, account, caller, err := r.applicationPeer()
		if err != nil || account != v.account || caller != v.caller {
			return errors.New("logging service: caller changed")
		}
		return nil
	}
	for {
		slice := min(viewPoll, time.Until(waitUntil))
		if slice > 0 && gate != nil {
			// The memory gate wakes the wait for an OA record; native
			// sources are read again every viewPoll.
			outcome, err := gate.Wait(ctx, slice, watch.Probe{Read: read, Recheck: recheck})
			if err != nil && ctx.Err() == nil {
				return wire.ViewPage{}, &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller changed"}
			}
			if outcome == watch.Answered || err != nil || ctx.Err() != nil {
				break
			}
			if outcome == watch.Unchanged {
				continue
			}
			// A full gate falls back to the timer for this slice.
		} else if answered, _ := read(); answered || slice <= 0 || ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(max(slice, 0))
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	if failed {
		return unavailableView(), nil
	}
	if err := recheck(); err != nil {
		return wire.ViewPage{}, &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller changed"}
	}
	page = wire.ViewPage{Outcome: wire.ViewOutcomePage, Rows: plainRows(rows), AtEnd: !more, Gaps: nonNilStrings(v.gaps), Refused: nonNilStrings(v.refused)}
	if page.Follow, err = r.sealView(state); err != nil {
		return unavailableView(), nil
	}
	return page, nil
}

func invalidView() wire.ViewPage {
	return wire.ViewPage{Outcome: wire.ViewOutcomeInvalid, Rows: []wire.ViewRow{}, Gaps: []string{}, Refused: []string{}}
}

func unavailableView() wire.ViewPage {
	return wire.ViewPage{Outcome: wire.ViewOutcomeUnavailable, Rows: []wire.ViewRow{}, Gaps: []string{}, Refused: []string{}}
}

func plainRows(rows []viewRow) []wire.ViewRow {
	out := make([]wire.ViewRow, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.row)
	}
	return out
}

func copySkip(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// begin proves the caller, validates the selection and decides its named
// programs and sources from rights alone (ruling 2026-11-23, sections 3, 4).
func (r viewReceiver) begin(selection wire.ViewSelection, maxRows int64) (*viewRequest, wire.ViewPage, error) {
	peer, account, caller, err := r.applicationPeer()
	if err != nil {
		return nil, wire.ViewPage{}, err
	}
	if maxRows < 1 || maxRows > 256 || !selection.IncludeOA && len(selection.Sources) == 0 || len(selection.Programs) > 64 || len(selection.Sources) > 8 || len(selection.Text) > 256 {
		return nil, invalidView(), nil
	}
	since, err := time.Parse(time.RFC3339Nano, selection.Since)
	if err != nil {
		return nil, invalidView(), nil
	}
	until := time.Now()
	if selection.Until != "" {
		if until, err = time.Parse(time.RFC3339Nano, selection.Until); err != nil {
			return nil, invalidView(), nil
		}
	}
	if !since.Before(until) {
		return nil, invalidView(), nil
	}
	seen := map[string]bool{}
	for _, program := range selection.Programs {
		if !identity.ValidCallerProgram(program) || seen["p:"+program] {
			return nil, invalidView(), nil
		}
		seen["p:"+program] = true
	}
	for _, source := range selection.Sources {
		if !sourceIDPattern.MatchString(source) || seen["s:"+source] {
			return nil, invalidView(), nil
		}
		seen["s:"+source] = true
	}
	_, history := r.out.(applicationHistoryProvider)
	if selection.IncludeOA && (!history || r.applicationPolicy.Check == nil || r.applicationPolicy.Fits == nil) {
		return nil, unavailableView(), nil
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	deadline := time.Now().Add(30 * time.Second)
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	_, boxed := identity.BoxSubjectOf(peer)
	v := &viewRequest{receiver: r.receiver, peer: peer, account: account, caller: caller, boxed: boxed, selection: selection, since: since, until: until,
		text: strings.ToLower(selection.Text), deadline: deadline.Add(-viewReplyMargin)}
	if err := v.decide(ctx); err != nil {
		return nil, unavailableView(), nil
	}
	return v, wire.ViewPage{Outcome: wire.ViewOutcomePage}, nil
}

// decide decides the reader as the person's own viewer or not, and each
// named program and source, from rights alone. It runs on every page and
// every read of a wait; no decision is kept across them (LOG-V2). A decision
// that cannot be obtained is errViewUnavailable, never a refusal.
func (v *viewRequest) decide(ctx context.Context) error {
	v.person = v.memoryPersonAdmits(ctx, v.peer) == nil
	v.targets, v.sources, v.refused, v.decided, v.image = nil, nil, nil, map[string]bool{}, 0
	unavailable := func(err error) bool {
		return ctx.Err() != nil || errors.Is(err, ErrHistoryPolicyUnavailable) || errors.Is(err, ErrSourcePolicyUnavailable)
	}
	if v.selection.IncludeOA {
		for _, program := range v.selection.Programs {
			// A box names a box alone: the service never prepares a target
			// from a path a box names (LOG-B1).
			if v.boxed && !identity.ValidOneBoxSubject(program) {
				v.refused = append(v.refused, program)
				continue
			}
			target, err := logstore.PrepareApplicationResource(program)
			if err != nil {
				v.refused = append(v.refused, program)
				continue
			}
			if !v.person && !v.ownRecords(v.peer, target.Program, v.caller) && !v.imageReader(ctx, v.peer, target.Program) {
				if _, err := v.applicationPolicy.Check(ctx, v.peer, ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionOneApp, Target: target}); err != nil {
					if unavailable(err) {
						return errViewUnavailable
					}
					v.refused = append(v.refused, program)
					continue
				}
			}
			v.targets = append(v.targets, target)
		}
	}
	for _, id := range v.selection.Sources {
		var adapter SourceAdapter
		if v.receiver.sources != nil {
			adapter = v.receiver.sources.adapters[id]
		}
		_, windowed := adapter.(windowReader)
		switch {
		case v.boxed:
			v.refused = append(v.refused, id)
			continue
		case v.sourcePolicy == nil || adapter == nil || !windowed:
			v.gapOnce(id)
			continue
		case v.person && id != ProtectedSourceID:
		default:
			if err := v.sourcePolicy(ctx, v.peer, SourceReadAction, SourceReadResource(id)); err != nil {
				if unavailable(err) {
					return errViewUnavailable
				}
				v.refused = append(v.refused, id)
				continue
			}
		}
		v.sources = append(v.sources, id)
	}
	return nil
}

// digest binds a cursor to its selection.
func (v *viewRequest) digest() string {
	encoded := wire.EncodeViewSelection(&v.selection)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

// oaSelected reports whether the selection reads OA records at all.
func (v *viewRequest) oaSelected() bool {
	return v.selection.IncludeOA && (len(v.selection.Programs) == 0 || len(v.targets) > 0)
}

// targetOf is the named target an emitter belongs to, 0 when the selection
// names none, and -1 when it is outside the selection.
func (v *viewRequest) targetOf(emitter logstore.Emitter) int {
	if len(v.selection.Programs) == 0 {
		return 0
	}
	resource := emitter.Resource()
	for i, target := range v.targets {
		if logstore.SameApplicationResource(target, resource) {
			return i
		}
	}
	return -1
}

// imageReader is receiver.imageReader with the peer's image decided once
// per decision round, however many runtime rows the round reads.
func (v *viewRequest) imageReader(ctx context.Context, peer *identity.Peer, target string) bool {
	if !v.imageTarget(peer, target) {
		return false
	}
	if v.image == 0 {
		v.image = -1
		if v.imagePeer(ctx, peer) {
			v.image = 1
		}
	}
	return v.image == 1
}

// admits decides an emitter as reader@2 decides it, once per decision round.
// A box with no named program reads its own records alone.
func (v *viewRequest) admits(ctx context.Context, emitter *logstore.Emitter) bool {
	if emitter == nil || emitter.Account != v.account {
		return false
	}
	target := v.targetOf(*emitter)
	if target < 0 {
		return false
	}
	resource := emitter.Resource()
	key := string(logstore.EncodeApplicationResource(resource))
	if !v.person && emitter.Subject != "" && !v.ownRecords(v.peer, resource.Program, v.caller) && v.imageReader(ctx, v.peer, resource.Program) {
		// A row about another caller's request stays with that caller and
		// the person.
		return false
	}
	if allowed, ok := v.decided[key]; ok {
		return allowed
	}
	allowed := v.person && v.personReadsResource(ctx, v.peer, resource) || v.ownRecords(v.peer, resource.Program, v.caller) || v.imageReader(ctx, v.peer, resource.Program)
	if !allowed && !(v.boxed && len(v.selection.Programs) == 0) {
		query := ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionAllApps, Emitters: []wire.ApplicationLogResource{resource}}
		if len(v.selection.Programs) > 0 {
			query = ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionOneApp, Target: v.targets[target], Emitters: []wire.ApplicationLogResource{resource}}
		}
		if v.applicationPolicy.Fits(v.peer, query) {
			decided, err := v.applicationPolicy.Check(ctx, v.peer, query)
			allowed = err == nil && len(decided) == 1 && decided[0]
		}
	}
	v.decided[key] = allowed
	serving := v.applicationPolicy.ServingProgram
	if !allowed && len(v.selection.Programs) == 0 && serving != "" && identity.SameSubjectProgram(resource.Program, serving) && !slices.Contains(v.refused, serving) {
		// The runtime's own rows are left out for lack of permission: the
		// page names it, so an empty view is never mistaken for no rows.
		v.refused = append(v.refused, serving)
	}
	return allowed
}

// oaRow is an OA record as this reader sees it, or false when the filters
// leave it out: .private per LOG-P12, then level and text on what is shown.
func (v *viewRequest) oaRow(private *privateReader, record wire.Record, emitter logstore.Emitter, tier wire.ViewTier) (viewRow, bool) {
	at, err := time.Parse(time.RFC3339Nano, record.Time)
	if err != nil {
		return viewRow{}, false
	}
	record = private.record(record, emitter.Program)
	program := emitter.Program
	if len(program) > viewProgramBytes {
		// ViewRow.program is bounded on the wire; the row still shows.
		program = ""
		if v.onError != nil {
			v.onError(errors.New("log view: a program path longer than 1024 bytes is left out of a row"))
		}
	}
	row := wire.ViewRow{Source: "oa", Record: record, Tier: tier, Program: program}
	return viewRow{row: row, at: at}, v.passes(row)
}

// nativeRow is a native entry redacted with the service's catalogue and on
// OA's level scale; an entry that cannot be redacted is left out.
func (v *viewRequest) nativeRow(id string, entry SourceEntry) (viewRow, bool) {
	at, err := time.Parse(time.RFC3339Nano, entry.Record.Time)
	if err != nil {
		return viewRow{}, false
	}
	record, ok := redactWire(entry.Record)
	if !ok {
		return viewRow{}, false
	}
	record.Level = nativeViewLevel(id, record.Level)
	row := wire.ViewRow{Source: id, Record: record, Producer: entry.Producer, Tier: wire.ViewTierNative}
	return viewRow{row: row, at: at}, v.passes(row)
}

// redactWire applies the service's catalogue (LOG-S19) to a wire record.
func redactWire(record wire.Record) (wire.Record, bool) {
	decoded, err := logstore.DecodeRecord(wire.Encode(&record))
	if err != nil {
		return record, false
	}
	encoded, err := logstore.Redact(decoded).Encode()
	if err != nil {
		return record, false
	}
	again, err := wire.Decode(encoded)
	if err != nil {
		return record, false
	}
	return *again, true
}

func (v *viewRequest) passes(row wire.ViewRow) bool {
	if v.selection.MinLevel != nil && row.Record.Level < *v.selection.MinLevel {
		return false
	}
	if v.text == "" {
		return true
	}
	if strings.Contains(strings.ToLower(row.Record.Msg), v.text) {
		return true
	}
	for _, value := range row.Record.Attrs {
		if strings.Contains(strings.ToLower(value), v.text) {
			return true
		}
	}
	return false
}

func (v *viewRequest) callContext() context.Context {
	if v.receiver.ctx != nil {
		return v.receiver.ctx
	}
	return context.Background()
}

// rowBudget is the bytes a page's rows may take: one frame less its cursors,
// refusals, gaps and a margin.
func (v *viewRequest) rowBudget() int {
	fixed := 2*maxViewCursor + 8<<10
	for _, s := range v.refused {
		fixed += 6*len(s) + 8
	}
	for _, s := range v.gaps {
		fixed += 6*len(s) + 8
	}
	return viewFrameBytes - fixed
}

// rowSize is a row's encoded bytes, as the page carries it.
func rowSize(row *wire.ViewRow) (size int) {
	defer func() {
		if recover() != nil {
			size = viewFrameBytes
		}
	}()
	return len(wire.EncodeViewRow(row)) + 2
}

// fitRow cuts a row that alone would not fit the budget: its message to
// 16 KiB and its attributes to logging.truncated, so a page always advances.
func fitRow(row viewRow, budget int) (viewRow, int) {
	size := rowSize(&row.row)
	if size <= budget {
		return row, size
	}
	record := row.row.Record
	record.Msg = cutUTF8(record.Msg, recordTextBytes)
	record.Attrs = map[string]string{"logging.truncated": "true"}
	record.Identity = nil
	row.row.Record = record
	row.row.Producer = nil
	return row, rowSize(&row.row)
}

// keepNewest holds the newest rows seen, at most limit once trimmed.
type keepNewest struct {
	rows  []viewRow
	limit int
}

func (k *keepNewest) add(row viewRow) {
	k.rows = append(k.rows, row)
	if len(k.rows) >= 2*k.limit+64 {
		k.trim()
	}
}

func (k *keepNewest) trim() {
	sort.SliceStable(k.rows, func(i, j int) bool { return k.rows[i].at.After(k.rows[j].at) })
	if len(k.rows) > k.limit {
		clear(k.rows[k.limit:])
		k.rows = k.rows[:k.limit]
	}
}

// older returns up to n rows at or before boundary, newest first, past the
// rows of each source already returned at the boundary instant; more is true
// when older rows remain or the scan stopped. The OA scan widens from
// boundary toward since, fourfold each time, until the page fills.
func (v *viewRequest) older(boundary time.Time, skip map[string]int, n int) ([]viewRow, bool) {
	ctx := v.callContext()
	private := v.privateReader(ctx, v.peer, v.caller)
	afterGap := func() {
		clear(v.decided)
		v.person = v.person && v.memoryPersonAdmits(ctx, v.peer) == nil
		private = v.privateReader(ctx, v.peer, v.caller)
	}
	skipped := 0
	for _, count := range skip {
		skipped += count
	}
	need := n + skipped + 1
	var oa []viewRow
	stopped := false
	if v.oaSelected() {
		if err := flushQueued(v.out); err != nil {
			// The page names OA in gaps, and the cause goes to the log.
			v.gapOnce("oa")
			if v.onError != nil {
				v.onError(fmt.Errorf("log view: %w", err))
			}
		}
		start := boundary.Add(-viewFirstSpan)
		examined := 0
		for {
			if start.Before(v.since) {
				start = v.since
			}
			kept := &keepNewest{limit: need}
			consider := func(record wire.Record, emitter *logstore.Emitter, tier wire.ViewTier) bool {
				examined++
				if examined > viewScanMax || time.Now().After(v.deadline) || ctx.Err() != nil {
					return false
				}
				at, err := time.Parse(time.RFC3339Nano, record.Time)
				if err != nil || at.Before(start) || at.After(boundary) || !v.admits(ctx, emitter) {
					return true
				}
				if row, ok := v.oaRow(private, record, *emitter, tier); ok {
					kept.add(row)
				}
				return true
			}
			complete := v.scanDisk(ctx, start, consider, afterGap)
			if complete {
				if memory, ok := v.out.(memoryHistoryProvider); ok && memory.MemoryAvailable() {
					var after uint64
				memory:
					for {
						page := memory.ReadMemory(logstore.MemoryQuery{After: after, MemoryOnly: true, Limit: 256})
						for _, record := range page.Records {
							emitter := record.Emitter
							if !consider(record.Record, &emitter, wire.ViewTierMemory) {
								complete = false
								break memory
							}
						}
						if page.AtEnd || page.Next == after {
							break
						}
						after = page.Next
					}
				}
			}
			if !complete {
				// The stretch scanned before is whole; a partial one is not.
				// With no whole stretch the OA part ends here, named in gaps,
				// so a reader never pages on a cursor that cannot advance.
				stopped = len(oa) > 0
				v.gapOnce("oa")
				break
			}
			kept.trim()
			oa = kept.rows
			if len(oa) >= need || !start.After(v.since) {
				break
			}
			start = boundary.Add(-4 * boundary.Sub(start))
		}
	}
	rows := append([]viewRow(nil), oa...)
	for _, id := range v.sources {
		if time.Now().After(v.deadline) || ctx.Err() != nil {
			stopped = true
			break
		}
		reader, _ := v.receiver.sources.adapters[id].(windowReader)
		entries, _, err := reader.readWindow(ctx, v.since, boundary, true, min(need, packageNativeMax))
		if err != nil {
			v.gapOnce(id)
			continue
		}
		if len(entries) == min(need, packageNativeMax) {
			// The source may hold older rows past those read.
			stopped = stopped || len(entries) == packageNativeMax
		}
		for _, entry := range entries {
			if row, ok := v.nativeRow(id, entry); ok {
				rows = append(rows, row)
			}
		}
	}
	// Newest first by instant; equal instants keep each source's own order.
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].at.After(rows[j].at) })
	skippedAt := map[string]int{}
	out := make([]viewRow, 0, n)
	budget := v.rowBudget()
	used := 0
	more := stopped
	for _, row := range rows {
		if row.at.After(boundary) {
			continue
		}
		if row.at.Equal(boundary) && skippedAt[row.row.Source] < skip[row.row.Source] {
			skippedAt[row.row.Source]++
			continue
		}
		if len(out) == n {
			more = true
			break
		}
		fitted, size := fitRow(row, budget-used)
		if used+size > budget && len(out) > 0 {
			more = true
			break
		}
		used += size
		out = append(out, fitted)
	}
	if len(out) == n && len(rows) > len(out) {
		more = true
	}
	return out, more
}

// nativeViewLevel puts a native row's severity on OA's level scale, so one
// min_level selects alike across sources. A source reader keeps the
// platform's own scale: the Windows Event Log's 1 critical to 5 verbose,
// and syslog priorities 0 emergency to 7 debug, which the journal uses and
// the macOS unified log's adapter maps onto.
func nativeViewLevel(source string, level int64) int64 {
	if strings.HasPrefix(source, "windows/") {
		switch level {
		case 1, 2:
			return int64(logstore.LevelError)
		case 3:
			return int64(logstore.LevelWarn)
		case 5:
			return int64(logstore.LevelDebug)
		}
		return int64(logstore.LevelInfo)
	}
	switch {
	case level <= 3:
		return int64(logstore.LevelError)
	case level == 4:
		return int64(logstore.LevelWarn)
	case level >= 7:
		return int64(logstore.LevelDebug)
	}
	return int64(logstore.LevelInfo)
}

// flushQueued writes the store's queued batch before a scan. A record the
// store persists at admission waits in that batch for up to its interval;
// the memory pass reads only records never persisted, and the scan reads
// only the disk, so without the write such a record appears in neither, and
// a follow cursor taken at the ring's end then never returns it. A failed
// write is returned: the records it held may be missing from the scan.
func flushQueued(out any) error {
	if store, ok := out.(interface{ Flush() error }); ok {
		if err := store.Flush(); err != nil {
			return fmt.Errorf("writing the queued log records before the scan: %w", err)
		}
	}
	return nil
}

// scanDisk reads retained history from its position at start to its end.
// False means the reader's budget or deadline stopped the stretch.
func (v *viewRequest) scanDisk(ctx context.Context, start time.Time, consider func(wire.Record, *logstore.Emitter, wire.ViewTier) bool, afterGap func()) bool {
	if ctx.Err() != nil || time.Now().After(v.deadline) {
		return false
	}
	provider := v.out.(applicationHistoryProvider)
	cursor := ""
	if seeker, ok := v.out.(historySeeker); ok {
		position, outcome := seeker.SeekApplicationHistory(start)
		if outcome == wire.PageOutcomePage || outcome == wire.PageOutcomeGap && position != "" {
			cursor = position
		} else {
			v.gapOnce("oa")
			if outcome == wire.PageOutcomeGap {
				afterGap()
			}
			return true
		}
	}
	for ctx.Err() == nil && !time.Now().After(v.deadline) {
		scan, err := provider.ScanApplicationHistory(cursor)
		if err == nil && scan.Outcome == wire.PageOutcomeGap {
			v.gapOnce("oa")
			afterGap()
			if !historySkipForward(scan, cursor) {
				return true
			}
			cursor = scan.SkipTo
			continue
		}
		if err != nil || scan.Outcome != wire.PageOutcomePage {
			v.gapOnce("oa")
			return true
		}
		for _, row := range scan.Rows {
			if !row.InvalidEmitter && !consider(row.Record, row.Emitter, wire.ViewTierDisk) {
				return false
			}
		}
		if scan.AtEnd || scan.Next == cursor {
			return true
		}
		cursor = scan.Next
	}
	return false
}

// end is the Observe cursor at the current end of every selected source.
func (v *viewRequest) end() viewCursor {
	state := viewCursor{Version: 1, Account: v.account, Caller: v.caller, Digest: v.digest(), Mode: "follow", Native: map[string]string{}}
	if memory, ok := v.out.(memoryHistoryProvider); ok && memory.MemoryAvailable() {
		page := memory.ReadMemory(logstore.MemoryQuery{FromEnd: true, Limit: 1})
		state.Ring, state.Seq = memory.MemoryInstance(), page.Next
	}
	for _, id := range v.sources {
		if current, ok := v.receiver.sources.adapters[id].(SourceCurrentPosition); ok {
			if position, err := current.CurrentCursor(v.callContext()); err == nil {
				state.Native[id] = position
			}
		}
	}
	return state
}

// newer returns rows after state, oldest first, within one page's bytes, and
// the state after them. A position that no longer resolves fails open: it
// continues from the current end and names the source in gaps (LOG-V4).
func (v *viewRequest) newer(ctx context.Context, state viewCursor, n int) ([]viewRow, viewCursor, bool) {
	private := v.privateReader(ctx, v.peer, v.caller)
	var rows []viewRow
	more := false
	budget := v.rowBudget()
	used := 0
	next := state
	next.Native = map[string]string{}
	for k, val := range state.Native {
		next.Native[k] = val
	}
	if memory, ok := v.out.(memoryHistoryProvider); ok && memory.MemoryAvailable() {
		instance := memory.MemoryInstance()
		if state.Ring != instance {
			v.gap("oa")
			end := memory.ReadMemory(logstore.MemoryQuery{FromEnd: true, Limit: 1})
			next.Ring, next.Seq = instance, end.Next
		} else if v.oaSelected() {
			page := memory.ReadMemory(logstore.MemoryQuery{After: state.Seq, Limit: 256})
			if len(page.MissedFrom) > 0 {
				v.gap("oa")
			}
			stopped := false
			for _, record := range page.Records {
				emitter := record.Emitter
				if v.admits(ctx, &emitter) {
					if row, ok := v.oaRow(private, record.Record, emitter, wire.ViewTierMemory); ok {
						if len(rows) == n {
							stopped = true
							break
						}
						fitted, size := fitRow(row, budget-used)
						if used+size > budget && len(rows) > 0 {
							stopped = true
							break
						}
						used += size
						rows = append(rows, fitted)
					}
				}
				// The position advances past each record read.
				next.Seq = record.Seq
			}
			if stopped {
				more = true
			} else {
				next.Seq = page.Next
				more = !page.AtEnd
			}
		}
	}
	for _, id := range v.sources {
		remaining := min(budget-used, 65536)
		if len(rows) >= n || remaining < 4096 {
			more = true
			break
		}
		adapter := v.receiver.sources.adapters[id]
		position, known := next.Native[id]
		if !known {
			if current, ok := adapter.(SourceCurrentPosition); ok {
				if p, err := current.CurrentCursor(ctx); err == nil {
					next.Native[id] = p
				}
			}
			continue
		}
		page, err := adapter.Read(ctx, position, int64(n-len(rows)), int64(remaining))
		if err != nil {
			continue
		}
		if page.Outcome == wire.PageOutcomeGap {
			v.gap(id)
			if current, ok := adapter.(SourceCurrentPosition); ok {
				if p, err := current.CurrentCursor(ctx); err == nil {
					next.Native[id] = p
				}
			}
			continue
		}
		if page.Outcome != wire.PageOutcomePage {
			continue
		}
		for _, entry := range page.Entries {
			if row, ok := v.nativeRow(id, entry); ok {
				fitted, size := fitRow(row, budget-used)
				used += size
				rows = append(rows, fitted)
			}
		}
		next.Native[id] = page.Next
		more = more || !page.AtEnd
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].at.Before(rows[j].at) })
	return rows, next, more
}

// gap names a source that may have lost or repeated rows, once, and writes
// one log line about it.
func (v *viewRequest) gap(source string) {
	if v.gapOnce(source) && v.onError != nil {
		v.onError(fmt.Errorf("log view: %s continued from its current end after its position was lost", source))
	}
}

// gapOnce names a source in gaps once; it reports whether it was new.
func (v *viewRequest) gapOnce(source string) bool {
	for _, g := range v.gaps {
		if g == source {
			return false
		}
	}
	if len(v.gaps) == 16 {
		return false
	}
	v.gaps = append(v.gaps, source)
	return true
}

// lost names OA and every selected source in gaps after a cursor of an
// earlier runtime, which fails open (LOG-V4).
func (v *viewRequest) lost() {
	if v.selection.IncludeOA {
		v.gap("oa")
	}
	for _, id := range v.sources {
		v.gap(id)
	}
}

func (r *receiver) sealView(c viewCursor) (string, error) {
	plain, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	sealed, err := cursorcodec.Seal(r.applicationSeal, plain, []byte(viewCursorProfile))
	if err != nil {
		return "", err
	}
	if len(sealed) > maxViewCursor {
		return "", errors.New("logging: view cursor too large")
	}
	return sealed, nil
}

// openView opens a cursor this runtime sealed; false when it did not.
func (r *receiver) openView(value string) (viewCursor, bool) {
	var c viewCursor
	if len(value) > maxViewCursor || r.applicationSeal == nil {
		return c, false
	}
	plain, err := cursorcodec.Unseal(r.applicationSeal, value, []byte(viewCursorProfile))
	if err != nil || json.Unmarshal(plain, &c) != nil || c.Version != 1 {
		return c, false
	}
	return c, true
}
