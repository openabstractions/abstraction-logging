package service

import (
	"crypto/rand"
	cursorcodec "github.com/openabstractions/abstraction-watch/go/cursor"
	"strconv"
	"time"

	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"errors"
	watch "github.com/openabstractions/abstraction-watch/go"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"
	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// ApplicationHistoryQuery is receiving evidence, never a serialized grant.
// Check admits Selection and evaluates all Emitters in one final Rights snapshot.
type ApplicationHistoryQuery struct {
	Selection wire.ApplicationLogSelection
	Target    wire.ApplicationLogResource
	Emitters  []wire.ApplicationLogResource
	// AboutCaller admits ReadAboutCaller under caller-log@1. Selection,
	// Target and Emitters are then unused: records are chosen by the private
	// subject stamp, not by emitter.
	AboutCaller bool
}
type ApplicationHistoryPolicy struct {
	Check func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error)
	// Fits budgets the complete encoded shared batch/frame, including caller and
	// selection admission. It uses the same builder as Check.
	Fits func(*identity.Peer, ApplicationHistoryQuery) bool
	// Person admits the person's own log viewer, which the composition names,
	// to read every application's records in memory (LOG-P11). Nil admits no
	// caller this way. It is rechecked after every wait and before records
	// return.
	Person func(context.Context, *identity.Peer) error
	// RuntimeTargets lists the serving runtime's one-app targets. The
	// person's own log viewer reads them under Person's admission (LOG-P11),
	// and a caller Runtime admits reads them on every path. Nil
	// admits nobody either way.
	RuntimeTargets func(context.Context) []wire.ApplicationLogResource
	// Runtime decides history.read on the runtime's records for peer. The
	// composition names the subject: an admitted kept agent connection reads
	// as its enrolled agent, and the shared gateway image is refused. Nil
	// admits nobody this way. It is decided again at every Check.
	Runtime func(context.Context, *identity.Peer) error
	// ServingProgram is the runtime's own program. Every process of its
	// image shares that file identity.
	ServingProgram string
	// Serving reports whether peer is the serving runtime process. For
	// ServingProgram, LOG-P11's own-records rule and LOG-P12's emitter match
	// admit only a peer Serving accepts. Nil admits nobody this way.
	Serving func(*identity.Peer) bool
	// SameImage reports whether peer runs the runtime's own image: the
	// same held image file, by file identity and digest. Such a reader,
	// the account's own CLI, reads the runtime's rows as its own program
	// in the view, except rows about another caller's requests and private
	// values. Nil admits nobody this way.
	SameImage func(*identity.Peer) bool
}
type applicationHistoryProvider interface {
	ApplicationHistoryAvailable() bool
	ScanApplicationHistory(string) (logstore.HistoryScan, error)
	HistoryGate() *watch.Gate
}

// historySeeker is the owned provider's positioning by record time.
type historySeeker interface {
	SeekApplicationHistory(time.Time) (string, wire.PageOutcome)
}

// historySkipForward recognizes only a forward native position in the same
// store epoch. At an empty cursor, Start identifies the physical gap itself.
func historySkipForward(scan logstore.HistoryScan, cursor string) bool {
	codec := cursorcodec.Codec{Separator: ":"}
	before, ok := codec.Parse(scan.Start)
	after, found := codec.Parse(scan.SkipTo)
	if !ok || !found || before.Epoch == "" || !after.Bound(before.Epoch, before.Scope) {
		return false
	}
	from, errFrom := strconv.ParseInt(before.Payload, 10, 64)
	to, errTo := strconv.ParseInt(after.Payload, 10, 64)
	if errFrom != nil || errTo != nil || from < 0 || to <= from ||
		before.Payload != strconv.FormatInt(from, 10) || after.Payload != strconv.FormatInt(to, 10) {
		return false
	}
	if cursor == "" || cursor == scan.Start {
		return true
	}
	requested, ok := codec.Parse(cursor)
	if !ok || !requested.Bound(before.Epoch, before.Scope) {
		return false
	}
	offset, err := strconv.ParseInt(requested.Payload, 10, 64)
	return err == nil && offset >= 0 && offset <= from && requested.Payload == strconv.FormatInt(offset, 10)
}

type applicationCursor struct {
	Version                                 int
	Account, Caller, InputProgram, Physical string
	Selection                               wire.ApplicationLogSelection
	Target                                  wire.ApplicationLogResource
	AboutCaller                             bool   `json:",omitempty"`
	Since                                   string `json:",omitempty"`
	Complete                                bool   `json:",omitempty"`
	// RuntimeLeftOut is set once a person's memory follow has left the
	// runtime's records out and said so.
	RuntimeLeftOut bool `json:",omitempty"`
}

const maxApplicationCursor = 128 << 10

func newApplicationSeal() (cipher.AEAD, error) {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}
func (h *Host) EnableApplicationHistoryPolicy(p ApplicationHistoryPolicy) error {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.serving || h.ctx.Err() != nil {
		return errors.New("logging service: configure application history before Serve")
	}
	if p.Check == nil || p.Fits == nil {
		return errors.New("logging service: complete application policy required")
	}
	p.Check = runtimeAdmittingCheck(p)
	h.applicationPolicy = p
	return nil
}

// runtimeAdmittingCheck admits a one-app query on a runtime target, and
// each runtime emitter of any query, for a caller Runtime admits. Every other
// target and emitter is decided by p.Check. A caller Runtime refuses keeps
// p.Check's answer, which an application-log rule on the runtime's program
// still decides.
func runtimeAdmittingCheck(p ApplicationHistoryPolicy) func(context.Context, *identity.Peer, ApplicationHistoryQuery) ([]bool, error) {
	check := p.Check
	if p.Runtime == nil || p.RuntimeTargets == nil {
		return check
	}
	return func(ctx context.Context, peer *identity.Peer, q ApplicationHistoryQuery) ([]bool, error) {
		if q.AboutCaller {
			return check(ctx, peer, q)
		}
		targets := p.RuntimeTargets(ctx)
		isRuntime := func(resource wire.ApplicationLogResource) bool {
			for _, target := range targets {
				if logstore.SameApplicationResource(target, resource) {
					return true
				}
			}
			return false
		}
		runtimeEmitters := 0
		for _, emitter := range q.Emitters {
			if isRuntime(emitter) {
				runtimeEmitters++
			}
		}
		oneRuntime := q.Selection == wire.ApplicationLogSelectionOneApp && isRuntime(q.Target)
		if !oneRuntime && runtimeEmitters == 0 {
			return check(ctx, peer, q)
		}
		if err := p.Runtime(ctx, peer); err != nil {
			if runtimeLogRefuses(err) {
				return nil, err
			}
			return check(ctx, peer, q)
		}
		allowed := make([]bool, len(q.Emitters))
		rest := ApplicationHistoryQuery{Selection: q.Selection, Target: q.Target}
		index := []int{}
		for i, emitter := range q.Emitters {
			if oneRuntime || isRuntime(emitter) {
				allowed[i] = true
				continue
			}
			rest.Emitters = append(rest.Emitters, emitter)
			index = append(index, i)
		}
		if oneRuntime && len(rest.Emitters) == 0 {
			return allowed, nil
		}
		if !oneRuntime && len(rest.Emitters) == 0 && q.Selection == wire.ApplicationLogSelectionOneApp {
			// A one-app read of another program's target is that target's
			// rule's decision even when every emitter is the runtime.
			if _, err := check(ctx, peer, rest); err != nil {
				return nil, err
			}
			return allowed, nil
		}
		decided, err := check(ctx, peer, rest)
		if err != nil {
			return nil, err
		}
		for j, i := range index {
			allowed[i] = decided[j]
		}
		return allowed, nil
	}
}

// ErrRuntimeLogBlocked is the person's typed block on reading the runtime's records. It
// refuses every reader of the runtime's records, the deprecated
// application-log rule on the runtime's program included.
var ErrRuntimeLogBlocked = errors.New("logging service: the person blocked reading the runtime's records")

// ErrRuntimeLogRefused is a reader the runtime never admits to its records,
// such as a box or the shared gateway image. No application-log rule on the
// runtime's program admits it either.
var ErrRuntimeLogRefused = errors.New("logging service: this reader may not read the runtime's records")

// runtimeLogRefuses reports whether a runtime-log decision refuses the
// reader: a block, a reader the runtime never admits, or a decision that
// cannot be made.
func runtimeLogRefuses(err error) bool {
	return errors.Is(err, ErrHistoryPolicyUnavailable) || errors.Is(err, ErrRuntimeLogBlocked) || errors.Is(err, ErrRuntimeLogRefused)
}

func (h *Host) ApplicationHistoryAvailable() bool {
	p, ok := h.out.(applicationHistoryProvider)
	return ok && p.ApplicationHistoryAvailable() && h.applicationPolicy.Check != nil && h.applicationPolicy.Fits != nil
}

func (r *receiver) applicationPeer() (*identity.Peer, string, string, error) {
	peer, err := r.call.Peer()
	if err != nil {
		return nil, "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller identity unavailable"}
	}
	account, program, err := applicationSubject(peer, r.owner)
	if err != nil {
		return nil, "", "", err
	}
	return peer, account, program, nil
}

// policyRefusal carries a policy decision through the shared waiter.
type policyRefusal struct{ err error }

func (p policyRefusal) Error() string { return p.err.Error() }

// applicationSubject names an application history caller and refuses in the
// order the reply reports: an unproven user, then a program SubjectOf cannot
// name, then an account that is not the owner's.
func applicationSubject(peer *identity.Peer, owner string) (string, string, error) {
	if peer == nil {
		return "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller identity unavailable"}
	}
	if _, err := peer.User.AtLeast(listen.Program.User); err != nil {
		return "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeIdentityRequired, Message: "native account required"}
	}
	subject, verdict := identity.AdmitOwner(peer, identity.Need{User: listen.Program.User, Path: listen.Program.Path}, owner)
	switch verdict {
	case identity.OwnerAdmitted:
	case identity.OwnerOtherAccount:
		return "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeWrongUser, Message: "history belongs to another user"}
	case identity.OwnerIdentityRequired:
		return "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeIdentityRequired, Message: "native program required"}
	default:
		return "", "", &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller identity unavailable"}
	}
	return subject.Account, subject.Program, nil
}
func appPolicyOutcome(err error) wire.HistoryPageOutcome {
	if errors.Is(err, ErrHistoryPolicyUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return wire.HistoryPageOutcomeUnavailable
	}
	return wire.HistoryPageOutcomeNotPermitted
}
func (r *receiver) openApplicationCursor(value string) (applicationCursor, error) {
	var c applicationCursor
	if value == "" || len(value) > maxApplicationCursor || r.applicationSeal == nil {
		return c, errors.New("logging: invalid cursor")
	}
	plain, err := cursorcodec.Unseal(r.applicationSeal, value, []byte(logstore.ApplicationLogResourceProfile))
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(plain, &c)
	if err != nil || c.Version != 1 {
		return c, errors.New("logging: invalid cursor")
	}
	return c, nil
}
func (r *receiver) sealApplicationCursor(c applicationCursor) (string, error) {
	plain, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	result, err := cursorcodec.Seal(r.applicationSeal, plain, []byte(logstore.ApplicationLogResourceProfile))
	if err != nil {
		return "", err
	}
	if len(result) > maxApplicationCursor {
		return "", errors.New("logging: cursor too large")
	}
	return result, nil
}

type applicationReceiver struct{ *receiver }

type applicationReadMode int

const (
	readApplication applicationReadMode = iota
	observeApplication
	readCompleteApplication
)

var errIncompleteApplicationHistory = errors.New("logging: application history has withheld records")

func (a *applicationReceiver) Ready() (bool, string) {
	provider, ok := a.out.(applicationHistoryProvider)
	if !ok || !provider.ApplicationHistoryAvailable() {
		return false, "owned retained application history required"
	}
	if a.applicationPolicy.Check == nil || a.applicationPolicy.Fits == nil {
		return false, "typed application policy required"
	}
	return true, ""
}

func (a *applicationReceiver) Read(target wire.ApplicationLogTarget, cursor string, maxRecords, maxBytes int64) (wire.ApplicationLogPage, error) {
	return a.applicationRead(nil, target, cursor, maxRecords, maxBytes, 0, readApplication)
}

func (a *applicationReceiver) ReadComplete(target wire.ApplicationLogTarget, cursor string, maxRecords, maxBytes int64) (wire.CompleteLogPage, error) {
	page, err := a.applicationRead(nil, target, cursor, maxRecords, maxBytes, 0, readCompleteApplication)
	if errors.Is(err, errIncompleteApplicationHistory) {
		return wire.CompleteLogPage{Outcome: wire.CompleteLogOutcomeIncomplete, Records: []wire.Record{}, Next: cursor}, nil
	}
	if err != nil {
		return wire.CompleteLogPage{}, err
	}
	return wire.CompleteLogPage{Outcome: wire.CompleteLogOutcome(page.Outcome), Records: page.Records, Next: page.Next, AtEnd: page.AtEnd}, nil
}

// ReadAboutCaller returns only rows whose private subject stamp names the proven
// caller (LOG-P9). The bound caller is the subject; no argument names one.
func (a *applicationReceiver) ReadAboutCaller(since, cursor string, maxRecords, maxBytes int64) (wire.ApplicationLogPage, error) {
	return a.applicationRead(&since, wire.ApplicationLogTarget{}, cursor, maxRecords, maxBytes, 0, readApplication)
}

// ObserveAboutCaller returns what ReadAboutCaller returns after cursor,
// waiting up to waitMS for a record when the cursor is at the end. The bounds,
// caller binding and policy are ReadAboutCaller's (rulings 2026-11-24
// generated-only-2, 5).
func (a *applicationReceiver) ObserveAboutCaller(since, cursor string, maxRecords, maxBytes, waitMS int64) (wire.ApplicationLogPage, error) {
	return a.applicationRead(&since, wire.ApplicationLogTarget{}, cursor, maxRecords, maxBytes, waitMS, observeApplication)
}
func (a *applicationReceiver) Observe(target wire.ApplicationLogTarget, cursor string, maxRecords, maxBytes, waitMS int64) (wire.ApplicationLogPage, error) {
	return a.applicationRead(nil, target, cursor, maxRecords, maxBytes, waitMS, observeApplication)
}

// applicationRead shares bounds, sealing and checks across persisted reads.
// A non-nil since selects the caller-log path.
func (r *receiver) applicationRead(since *string, target wire.ApplicationLogTarget, cursor string, maxRecords, maxBytes, waitMS int64, mode applicationReadMode) (wire.ApplicationLogPage, error) {
	refuse := func(out wire.HistoryPageOutcome) (wire.ApplicationLogPage, error) {
		return wire.ApplicationLogPage{Outcome: out, Records: []wire.Record{}, Next: cursor}, nil
	}
	peer, account, caller, err := r.applicationPeer()
	if err != nil {
		return wire.ApplicationLogPage{}, err
	}
	policyContext := r.ctx
	if policyContext == nil {
		policyContext = context.Background()
	}
	observe, complete := mode == observeApplication, mode == readCompleteApplication
	if observe && waitMS > 0 {
		policyContext = r.call.WaitContext()
	}
	about := since != nil
	var from time.Time
	if about {
		from, err = time.Parse(time.RFC3339Nano, *since)
		if err != nil || maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > 65536 || waitMS < 0 || waitMS > 30000 {
			return refuse(wire.HistoryPageOutcomeInvalid)
		}
	} else if maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > 65536 || waitMS < 0 || waitMS > 30000 ||
		complete && target.Selection != wire.ApplicationLogSelectionOneApp ||
		target.Selection != wire.ApplicationLogSelectionOneApp && target.Selection != wire.ApplicationLogSelectionAllApps ||
		target.Selection == wire.ApplicationLogSelectionOneApp && !identity.ValidCallerProgram(target.Program) ||
		target.Selection == wire.ApplicationLogSelectionAllApps && target.Program != "" {
		return refuse(wire.HistoryPageOutcomeInvalid)
	}
	// A box names only a box as a target: preparing a target reads the file
	// a path names, which the box may not reach (box admission ruling §3).
	if boxNamesAPath(caller, target) {
		return refuse(wire.HistoryPageOutcomeForbidden)
	}
	provider, ok := r.out.(applicationHistoryProvider)
	if !ok || !provider.ApplicationHistoryAvailable() {
		return refuse(wire.HistoryPageOutcomeUnsupported)
	}
	if r.applicationPolicy.Check == nil || r.applicationPolicy.Fits == nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	// A caller-log cursor records all_apps only so its sealed form stays a
	// valid selection; AboutCaller and Since decide what it reads.
	selection := target.Selection
	if about {
		selection = wire.ApplicationLogSelectionAllApps
	}
	state := applicationCursor{Version: 1, Account: account, Caller: caller, Selection: selection, InputProgram: target.Program, Physical: cursor, Complete: complete}
	if about {
		state.AboutCaller, state.Since = true, *since
	}
	if cursor != "" && cursor != logstore.EndCursor {
		state, err = r.openApplicationCursor(cursor)
		if err != nil || state.Account != account || state.Caller != caller || state.Selection != selection || state.InputProgram != target.Program ||
			state.AboutCaller != about || about && state.Since != *since || state.Complete != complete {
			return refuse(wire.HistoryPageOutcomeGap)
		}
		// A ReadMemory cursor addresses the memory rings, never the disk.
		if _, _, memory := memoryPosition(state.Physical); memory {
			return refuse(wire.HistoryPageOutcomeGap)
		}
		// Resumption uses sealed captured evidence. It never asks today's filesystem
		// to reinterpret the stream's old selector or any persisted emitter.
	} else if !about && target.Selection == wire.ApplicationLogSelectionOneApp {
		state.Target, err = logstore.PrepareApplicationResource(target.Program)
		if err != nil {
			return refuse(wire.HistoryPageOutcomeInvalid)
		}
	}
	query := ApplicationHistoryQuery{Selection: state.Selection, Target: state.Target}
	if about {
		query = ApplicationHistoryQuery{AboutCaller: true}
	}
	// A program reads its own records with no rule (LOG-P11, ruling O3).
	self := !about && state.Selection == wire.ApplicationLogSelectionOneApp && r.ownRecords(peer, state.Target.Program, caller)
	// person is set when the person's own log viewer reads a target the
	// composition lists (LOG-P11); it is decided again at every check.
	person := false
	check := func() ([]bool, error) {
		if person {
			if err := r.personTargetAdmits(policyContext, peer, state); err != nil {
				return nil, err
			}
		}
		if self || person {
			allowed := make([]bool, len(query.Emitters))
			for i := range allowed {
				allowed[i] = true
			}
			return allowed, nil
		}
		return r.applicationPolicy.Check(policyContext, peer, query)
	}
	if !r.applicationPolicy.Fits(peer, query) {
		return refuse(wire.HistoryPageOutcomeInvalid)
	}
	if _, err = check(); err != nil {
		if r.personTargetAdmits(policyContext, peer, state) != nil {
			return refuse(appPolicyOutcome(err))
		}
		person = true
	}
	// A fresh caller-log read seeks to since instead of walking from the
	// earliest retained row (LOG-P9); the sealed cursor keeps the position.
	if about && cursor == "" {
		if seeker, ok := r.out.(historySeeker); ok {
			seeked, outcome := seeker.SeekApplicationHistory(from)
			if outcome != wire.PageOutcomePage {
				return refuse(historyOutcome(outcome))
			}
			state.Physical = seeked
		}
	}
	// The provider's history gate bounds waiters (WATCH-W2); the host keeps
	// no second bound here.
	var scan logstore.HistoryScan
	position := state.Physical
	wait := time.Duration(0)
	if observe {
		wait = time.Duration(waitMS) * time.Millisecond
	}
	outcome, err := provider.HistoryGate().Wait(policyContext, wait, watch.Probe{
		Read: func() (bool, error) {
			next, err := provider.ScanApplicationHistory(position)
			if err != nil {
				return false, err
			}
			scan = next
			if scan.Outcome != wire.PageOutcomePage {
				return true, nil
			}
			position = scan.Next
			return len(scan.Rows) > 0 || !scan.AtEnd, nil
		},
		// The caller's selection is decided again after every read; the rows
		// themselves are decided once more below before any is returned.
		Recheck: func() error {
			if _, err := check(); err != nil {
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
		return wire.ApplicationLogPage{}, err
	default:
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	if outcome == watch.Busy || outcome == watch.Failed {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	if complete && scan.KnownGap {
		return refuse(wire.HistoryPageOutcomeGap)
	}
	if scan.Outcome != wire.PageOutcomePage {
		return refuse(historyOutcome(scan.Outcome))
	}
	indices := make(map[string]int)
	candidateIndex := make([]int, len(scan.Rows))
	for i := range candidateIndex {
		candidateIndex[i] = -1
	}
	effectiveNext := scan.Next
	effectiveEnd := scan.AtEnd
	for i, row := range scan.Rows {
		if row.InvalidEmitter {
			return refuse(wire.HistoryPageOutcomeCorrupt)
		}
		if row.Emitter == nil || row.Emitter.Account != account {
			continue
		}
		if about {
			// Only the runtime's owned writers set a subject stamp; the caller
			// sees the rows written about itself, never another program's.
			if logstore.SameCaller(row.Emitter.Subject, caller) && !recordBefore(row.Record.Time, from) {
				candidateIndex[i] = aboutCallerRow
			}
			continue
		}
		resource := row.Emitter.Resource()
		if state.Selection == wire.ApplicationLogSelectionOneApp && !logstore.SameApplicationResource(state.Target, resource) {
			continue
		}
		key := string(logstore.EncodeApplicationResource(resource))
		index, exists := indices[key]
		if !exists {
			proposed := query
			proposed.Emitters = append(append([]wire.ApplicationLogResource(nil), query.Emitters...), resource)
			if !r.applicationPolicy.Fits(peer, proposed) {
				if row.Before == scan.Start {
					return refuse(wire.HistoryPageOutcomeUnavailable)
				}
				effectiveNext = row.Before
				effectiveEnd = false
				break
			}
			query.Emitters = proposed.Emitters
			index = len(query.Emitters) - 1
			indices[key] = index
		}
		candidateIndex[i] = index
	}
	peer, finalAccount, finalCaller, err := r.applicationPeer()
	if err != nil {
		return wire.ApplicationLogPage{}, err
	}
	if finalAccount != account || finalCaller != caller {
		return wire.ApplicationLogPage{}, &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller changed"}
	}
	allowed, err := check()
	if err != nil {
		return refuse(appPolicyOutcome(err))
	}
	if len(allowed) != len(query.Emitters) {
		return refuse(appPolicyOutcome(ErrHistoryPolicyUnavailable))
	}
	if err = policyContext.Err(); err != nil {
		return wire.ApplicationLogPage{}, err
	}
	_, finalAccount, finalCaller, err = r.applicationPeer()
	if err != nil {
		return wire.ApplicationLogPage{}, err
	}
	if finalAccount != account || finalCaller != caller {
		return wire.ApplicationLogPage{}, &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller changed"}
	}
	// Emitters lists only matching identities from this scanned range. Refuse
	// before projecting or returning any records if a fresh verdict withholds one.
	if complete {
		for _, permit := range allowed {
			if !permit {
				return wire.ApplicationLogPage{}, errIncompleteApplicationHistory
			}
		}
	}
	page := wire.ApplicationLogPage{Outcome: wire.HistoryPageOutcomePage, Records: []wire.Record{}, AtEnd: effectiveEnd}
	used := int64(0)
	private := r.privateReader(policyContext, peer, caller)
	for i, row := range scan.Rows {
		if row.Before == effectiveNext {
			break
		}
		index := candidateIndex[i]
		if index != aboutCallerRow && (index < 0 || !allowed[index]) {
			continue
		}
		row.Record = private.record(row.Record, row.Emitter.Program)
		size := int64(len(wire.Encode(&row.Record)))
		if int64(len(page.Records)) >= maxRecords || used+size > maxBytes {
			if len(page.Records) == 0 {
				return refuse(wire.HistoryPageOutcomeRecordTooLarge)
			}
			effectiveNext = row.Before
			page.AtEnd = false
			break
		}
		page.Records = append(page.Records, row.Record)
		used += size
	}
	state.Physical = effectiveNext
	page.Next, err = r.sealApplicationCursor(state)
	if err != nil {
		return refuse(wire.HistoryPageOutcomeUnavailable)
	}
	return page, nil
}

// ownRecords reports whether a one-app target names the proven caller's own
// program. A shared interpreter runs many scripts under one program, so none
// of them reads the others' records this way (rights RIGHTS-R22's exclusion).
//
// For the runtime's own program (ServingProgram) the file identity is shared
// by every process of its image, so only the serving runtime process, which
// Serving recognizes, reads its records as its own. A nil Serving admits
// nobody this way (LOG-P11; ruling 2026-11-27).
func (r *receiver) ownRecords(peer *identity.Peer, target, caller string) bool {
	if !ownProgram(target, caller) {
		return false
	}
	serving := r.applicationPolicy.ServingProgram
	if serving == "" || !identity.SameSubjectProgram(target, serving) {
		return true
	}
	return peer != nil && r.applicationPolicy.Serving != nil && r.applicationPolicy.Serving(peer)
}

// ServingProcess returns a Serving that accepts only the process instance
// self names, compared by identity.SameProcessInstance: pid and pidversion on
// macOS, pid and creation time elsewhere (identity ID-M8). A reused process
// id carries another instance and fails.
func ServingProcess(self identity.Process) func(*identity.Peer) bool {
	if self.PID <= 0 || self.StartTime.IsZero() && self.Generation == 0 {
		return nil
	}
	return func(peer *identity.Peer) bool {
		if peer == nil {
			return false
		}
		// A kernel-proven process names the peer that connected or sent the
		// message. A macOS socket names only its most recent writer (ID-M1).
		proc, err := peer.Process.AtLeast(identity.ProofKernel)
		return err == nil && identity.SameProcessInstance(proc, self) == nil
	}
}

// ownProgram is LOG-P11's file-identity comparison.
// imageReader reports whether peer, other than the serving process, reads
// the runtime's records as its own program because it runs the runtime's
// image, unless the runtime's records refuse that reader: a box, or any
// reader once the person blocked reading them.
func (r *receiver) imageReader(ctx context.Context, peer *identity.Peer, target string) bool {
	return r.imageTarget(peer, target) && r.imagePeer(ctx, peer)
}

// imageTarget reports whether target is the serving runtime's program.
func (r *receiver) imageTarget(peer *identity.Peer, target string) bool {
	serving := r.applicationPolicy.ServingProgram
	return peer != nil && serving != "" && identity.SameSubjectProgram(target, serving)
}

// imagePeer reports whether peer runs the runtime's image and the runtime's
// records admit it. It opens the peer's file and makes a rights decision.
func (r *receiver) imagePeer(ctx context.Context, peer *identity.Peer) bool {
	if r.applicationPolicy.SameImage == nil || !r.applicationPolicy.SameImage(peer) {
		return false
	}
	if r.applicationPolicy.Runtime != nil {
		if err := r.applicationPolicy.Runtime(ctx, peer); runtimeLogRefuses(err) {
			return false
		}
	}
	return true
}

func ownProgram(target, caller string) bool {
	return identity.SameSubjectProgram(target, caller) && !identity.ScriptHostProgram(caller, identity.Code{})
}

// personTargetAdmits admits the person's own log viewer to a one-app target
// the composition lists, compared as LOG-P11's own-records rule compares. Every other
// target, and a composition that lists none, admits nobody this way.
func (r *receiver) personTargetAdmits(ctx context.Context, peer *identity.Peer, state applicationCursor) error {
	if !r.runtimeTarget(ctx, state) {
		return errNotPerson
	}
	if err := r.runtimeLogDecision(ctx, peer); err != nil {
		return err
	}
	return r.memoryPersonAdmits(ctx, peer)
}

// runtimeTarget reports whether state names one of the runtime's own
// programs that the composition lists.
func (r *receiver) runtimeTarget(ctx context.Context, state applicationCursor) bool {
	if state.AboutCaller || state.Selection != wire.ApplicationLogSelectionOneApp {
		return false
	}
	return r.runtimeResource(ctx, state.Target)
}

// runtimeResource reports whether resource is one of the runtime's own
// programs that the composition lists.
func (r *receiver) runtimeResource(ctx context.Context, resource wire.ApplicationLogResource) bool {
	if r.applicationPolicy.RuntimeTargets == nil {
		return false
	}
	for _, target := range r.applicationPolicy.RuntimeTargets(ctx) {
		if logstore.SameApplicationResource(target, resource) {
			return true
		}
	}
	return false
}

// personReadsResource is the one check of the person's own viewer for the
// records of resource: the runtime's own records need the runtime-log
// decision, and one that refuses or cannot be made leaves them out. Every
// person read asks it for each emitter it serves.
func (r *receiver) personReadsResource(ctx context.Context, peer *identity.Peer, resource wire.ApplicationLogResource) bool {
	return !r.runtimeResource(ctx, resource) || r.runtimeLogDecision(ctx, peer) == nil
}

// runtimeLogDecision is the refusal of the runtime-log decision for peer,
// or nil when it does not refuse.
func (r *receiver) runtimeLogDecision(ctx context.Context, peer *identity.Peer) error {
	if r.applicationPolicy.Runtime == nil {
		return nil
	}
	if err := r.applicationPolicy.Runtime(ctx, peer); runtimeLogRefuses(err) {
		return err
	}
	return nil
}

// aboutCallerRow marks a ReadAboutCaller row admitted by the caller-log check.
const aboutCallerRow = -2

// recordBefore reports whether a record's time is earlier than from. A time the
// record cannot state is treated as earlier, so it is never returned.
func recordBefore(value string, from time.Time) bool {
	at, err := time.Parse(time.RFC3339Nano, value)
	return err != nil || at.Before(from)
}

// boxNamesAPath reports a caller inside an OA box that names one application
// by its image path: the box reads its own records and other boxes' under
// rights, and never makes the service open a file it names (LOG-B1).
func boxNamesAPath(caller string, target wire.ApplicationLogTarget) bool {
	return identity.ValidOneBoxSubject(caller) && target.Selection == wire.ApplicationLogSelectionOneApp && !identity.ValidOneBoxSubject(target.Program)
}
