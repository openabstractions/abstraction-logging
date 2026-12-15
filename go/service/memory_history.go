package service

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// memoryHistoryProvider is a store with memory rings (LOG-S16, LOG-P11).
type memoryHistoryProvider interface {
	MemoryAvailable() bool
	MemoryInstance() string
	MemoryGate() *watch.Gate
	ReadMemory(logstore.MemoryQuery) logstore.MemoryPage
}

// Ruling A3 bounds a memory page at 256 records or 1 MiB. The reply also fits
// one default IPC frame; memoryFrameSlack leaves room for the envelope and the
// separators between records, and the sealed cursor is counted as well.
const (
	maxMemoryPageBytes = 1 << 20
	memoryFrameSlack   = 16 << 10
)

// memoryAdmission is how a memory read was admitted.
type memoryAdmission int

const (
	memoryByRights memoryAdmission = iota
	// memoryBySelf: a one-app read of the caller's own program (ruling O3).
	memoryBySelf
	// memoryByPerson: the person's own log viewer, which the composition
	// names through ApplicationHistoryPolicy.Person.
	memoryByPerson
)

// ReadMemory serves reader@2 ReadMemory (LOG-P11): the memory rings under
// the admission of Read, with the caller's own program and the person's
// viewer admitted as LOG-P11 states.
func (a *applicationReceiver) ReadMemory(target wire.ApplicationLogTarget, cursor string, maxRecords, maxBytes int64, memoryOnly bool, waitMS int64) (wire.ApplicationMemoryPage, error) {
	refuse := func(out wire.HistoryPageOutcome) (wire.ApplicationMemoryPage, error) {
		return wire.ApplicationMemoryPage{Outcome: out, Records: []wire.Record{}, Next: cursor}, nil
	}
	peer, account, caller, err := a.applicationPeer()
	if err != nil {
		return wire.ApplicationMemoryPage{}, err
	}
	if maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > maxMemoryPageBytes || waitMS < 0 || waitMS > 30000 ||
		len(cursor) > maxApplicationCursor ||
		target.Selection != wire.ApplicationLogSelectionOneApp && target.Selection != wire.ApplicationLogSelectionAllApps ||
		target.Selection == wire.ApplicationLogSelectionOneApp && !identity.ValidCallerProgram(target.Program) ||
		target.Selection == wire.ApplicationLogSelectionAllApps && target.Program != "" {
		return refuse(wire.HistoryPageOutcomeInvalid)
	}
	if boxNamesAPath(caller, target) {
		return refuse(wire.HistoryPageOutcomeForbidden)
	}
	provider, ok := a.out.(memoryHistoryProvider)
	if !ok || !provider.MemoryAvailable() {
		return refuse(wire.HistoryPageOutcomeUnsupported)
	}
	if a.applicationPolicy.Check == nil || a.applicationPolicy.Fits == nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	policyContext := a.ctx
	if policyContext == nil {
		policyContext = context.Background()
	}
	if waitMS > 0 {
		policyContext = a.call.WaitContext()
	}
	instance := provider.MemoryInstance()
	state := applicationCursor{Version: 1, Account: account, Caller: caller, Selection: target.Selection, InputProgram: target.Program}
	var after uint64
	fromEnd := cursor == logstore.EndCursor
	sealed := cursor != "" && !fromEnd
	if sealed {
		state, err = a.openApplicationCursor(cursor)
		if err != nil || state.Account != account || state.Caller != caller || state.Selection != target.Selection || state.InputProgram != target.Program || state.AboutCaller {
			return refuse(wire.HistoryPageOutcomeGap)
		}
		ring, position, ok := memoryPosition(state.Physical)
		if !ok || ring != instance {
			return refuse(wire.HistoryPageOutcomeGap)
		}
		after = position
	} else if target.Selection == wire.ApplicationLogSelectionOneApp {
		state.Target, err = logstore.PrepareApplicationResource(target.Program)
		if err != nil {
			return refuse(wire.HistoryPageOutcomeInvalid)
		}
	}
	query := ApplicationHistoryQuery{Selection: state.Selection, Target: state.Target}
	admission := memoryByRights
	if state.Selection == wire.ApplicationLogSelectionOneApp && a.ownRecords(peer, state.Target.Program, caller) {
		admission = memoryBySelf
	} else if !a.applicationPolicy.Fits(peer, query) {
		return refuse(wire.HistoryPageOutcomeInvalid)
	}
	// admit decides the selection; the per-emitter decision follows the read.
	admit := func() error {
		switch admission {
		case memoryBySelf:
			return nil
		case memoryByPerson:
			return a.memoryPersonReads(policyContext, peer, state)
		}
		if _, err := a.applicationPolicy.Check(policyContext, peer, query); err != nil {
			if a.memoryPersonReads(policyContext, peer, state) == nil {
				admission = memoryByPerson
				return nil
			}
			return policyRefusal{err}
		}
		return nil
	}
	if err := admit(); err != nil {
		var refused policyRefusal
		if errors.As(err, &refused) {
			err = refused.err
		}
		return refuse(appPolicyOutcome(err))
	}
	selected := func(em logstore.Emitter) bool {
		if em.Account != account {
			return false
		}
		return state.Selection == wire.ApplicationLogSelectionAllApps || logstore.SameApplicationResource(state.Target, em.Resource())
	}
	var page logstore.MemoryPage
	outcome, err := provider.MemoryGate().Wait(policyContext, time.Duration(waitMS)*time.Millisecond, watch.Probe{
		Read: func() (bool, error) {
			page = provider.ReadMemory(logstore.MemoryQuery{After: after, FromEnd: fromEnd, Select: selected, MemoryOnly: memoryOnly, Limit: int(maxRecords)})
			if fromEnd {
				// end fixes the current end when the call begins.
				after, fromEnd = page.Next, false
				return false, nil
			}
			if len(page.Records) == 0 && !page.AtEnd {
				return true, nil
			}
			if len(page.Records) == 0 {
				after = page.Next
			}
			return len(page.Records) > 0, nil
		},
		Recheck: func() error {
			if admission == memoryBySelf {
				return nil
			}
			if admission == memoryByPerson {
				if err := a.memoryPersonReads(policyContext, peer, state); err != nil {
					return policyRefusal{err}
				}
				return nil
			}
			if _, err := a.applicationPolicy.Check(policyContext, peer, query); err != nil {
				return policyRefusal{err}
			}
			return nil
		},
	})
	var refused policyRefusal
	switch {
	case err == nil:
	case errors.As(err, &refused):
		return refuse(appPolicyOutcome(refused.err))
	case policyContext.Err() != nil:
		return wire.ApplicationMemoryPage{}, err
	default:
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	if outcome == watch.Busy || outcome == watch.Failed {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	// Under rights admission every distinct emitter is decided in one final
	// snapshot, as Read decides them; blocked emitters are left out. So are
	// the applications whose lost records missed reports.
	next := page.Next
	atEnd := page.AtEnd
	candidate := make([]int, len(page.Records))
	var missedFrom []int
	if admission == memoryByRights {
		indices := map[string]int{}
		index := func(resource wire.ApplicationLogResource) (int, bool) {
			key := string(logstore.EncodeApplicationResource(resource))
			if i, exists := indices[key]; exists {
				return i, true
			}
			proposed := query
			proposed.Emitters = append(append([]wire.ApplicationLogResource(nil), query.Emitters...), resource)
			if !a.applicationPolicy.Fits(peer, proposed) {
				return 0, false
			}
			query.Emitters = proposed.Emitters
			indices[key] = len(query.Emitters) - 1
			return len(query.Emitters) - 1, true
		}
		for i, record := range page.Records {
			at, fits := index(record.Emitter.Resource())
			if !fits {
				if i == 0 {
					return refuse(wire.HistoryPageOutcomeUnavailable)
				}
				page.Records = page.Records[:i]
				candidate = candidate[:i]
				next, atEnd = page.Records[i-1].Seq, false
				break
			}
			candidate[i] = at
		}
		if sealed {
			for _, emitter := range page.MissedFrom {
				// An application past the batch budget is not reported missed.
				if at, fits := index(emitter.Resource()); fits {
					missedFrom = append(missedFrom, at)
				}
			}
		}
	}
	peer, finalAccount, finalCaller, err := a.applicationPeer()
	if err != nil {
		return wire.ApplicationMemoryPage{}, err
	}
	if finalAccount != account || finalCaller != caller {
		return wire.ApplicationMemoryPage{}, &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller changed"}
	}
	var allowed []bool
	switch admission {
	case memoryByRights:
		allowed, err = a.applicationPolicy.Check(policyContext, peer, query)
		if err == nil && len(allowed) != len(query.Emitters) {
			err = ErrHistoryPolicyUnavailable
		}
	case memoryByPerson:
		err = a.memoryPersonReads(policyContext, peer, state)
	}
	if err != nil {
		return refuse(appPolicyOutcome(err))
	}
	if err = policyContext.Err(); err != nil {
		return wire.ApplicationMemoryPage{}, err
	}
	missed := false
	if admission == memoryByRights {
		for _, at := range missedFrom {
			missed = missed || allowed[at]
		}
	} else {
		missed = sealed && len(page.MissedFrom) > 0
	}
	out := wire.ApplicationMemoryPage{Outcome: wire.HistoryPageOutcomePage, Records: []wire.Record{}, AtEnd: atEnd, Missed: missed}
	// The sealed cursor's size hardly varies with its position; one sealed at
	// the furthest position bounds the page's share of the frame.
	state.Physical = memoryCursor(instance, next)
	probe, err := a.sealApplicationCursor(state)
	if err != nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	budget := min(maxBytes, maxMemoryPageBytes-memoryFrameSlack-2*int64(len(probe)))
	used := int64(0)
	private := a.privateReader(policyContext, peer, caller)
	personDecided := map[string]bool{}
	personReads := func(em logstore.Emitter) bool {
		resource := em.Resource()
		key := string(logstore.EncodeApplicationResource(resource))
		reads, ok := personDecided[key]
		if !ok {
			reads = a.personReadsResource(policyContext, peer, resource)
			personDecided[key] = reads
		}
		return reads
	}
	for i, record := range page.Records {
		if admission == memoryByRights && !allowed[candidate[i]] {
			continue
		}
		if admission == memoryByPerson && !personReads(record.Emitter) {
			if !state.RuntimeLeftOut {
				state.RuntimeLeftOut = true
				slog.Warn("logging service: a memory follow of the person's viewer leaves the runtime's records out: the runtime-log decision refuses or cannot be made")
			}
			continue
		}
		record.Record = private.record(record.Record, record.Emitter.Program)
		size := int64(len(wire.Encode(&record.Record)))
		if used+size+1 > budget {
			if len(out.Records) == 0 {
				return refuse(wire.HistoryPageOutcomeRecordTooLarge)
			}
			next, out.AtEnd = page.Records[i-1].Seq, false
			break
		}
		out.Records = append(out.Records, record.Record)
		used += size + 1
	}
	state.Physical = memoryCursor(instance, next)
	out.Next, err = a.sealApplicationCursor(state)
	if err != nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	return out, nil
}

// memoryPersonReads admits the person's own viewer to a memory read; the
// runtime's own records also need the runtime-log decision.
func (r *receiver) memoryPersonReads(ctx context.Context, peer *identity.Peer, state applicationCursor) error {
	if r.runtimeTarget(ctx, state) {
		if err := r.runtimeLogDecision(ctx, peer); err != nil {
			return err
		}
	}
	return r.memoryPersonAdmits(ctx, peer)
}

// memoryPersonAdmits applies the composition's decision for the person's own
// log viewer. Without one it admits nobody this way.
func (r *receiver) memoryPersonAdmits(ctx context.Context, peer *identity.Peer) error {
	if r.applicationPolicy.Person == nil {
		return errNotPerson
	}
	if err := r.applicationPolicy.Person(ctx, peer); err != nil {
		return err
	}
	return ctx.Err()
}

var errNotPerson = errors.New("logging service: not the person's log viewer")

// A memory position is "m:<instance>:<seq>" inside the sealed cursor. Disk
// positions never take this form, so neither read accepts the other's cursor.
func memoryCursor(instance string, seq uint64) string {
	return "m:" + instance + ":" + strconv.FormatUint(seq, 10)
}

func memoryPosition(physical string) (string, uint64, bool) {
	rest, ok := strings.CutPrefix(physical, "m:")
	if !ok {
		return "", 0, false
	}
	instance, seq, ok := strings.Cut(rest, ":")
	if !ok || instance == "" {
		return "", 0, false
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	return instance, n, err == nil
}
