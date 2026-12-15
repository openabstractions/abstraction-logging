// Package service connects the generated logging interface to a provider using
// the shared identity-bound listener. Only this side holds the sink.
package service

import (
	"context"
	"crypto/cipher"
	"errors"
	"fmt"
	"os/user"
	"runtime"
	"sync"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/listen"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
	watch "github.com/openabstractions/abstraction-watch/go"
)

type Host struct {
	listener          listen.Listener
	out               logstore.Sink
	owner             string
	ctx               context.Context
	cancel            context.CancelFunc
	closeOnce         sync.Once
	workers           sync.WaitGroup
	calls             listen.CallAdmission
	observers         chan struct{}
	lifecycle         sync.Mutex
	serving           bool
	history           HistoryPolicy
	sources           *SourceService
	sourcePolicy      SourcePolicy
	protected         ProtectedSourceReads
	applicationPolicy ApplicationHistoryPolicy
	applicationSeal   cipher.AEAD
	// packages holds the debug packages of a store that retains history.
	packages *packager
	// OnError reports refused requests and provider failures to the host operator.
	// It may be called concurrently. It is never a response to a one-way call.
	OnError func(error)
	// OnStopped is called when admission stops, before active writes drain.
	// Assign it before Serve. It must return promptly.
	OnStopped func()
	// KeepInfoMilestone recognizes an owned message from the bound writer
	// before the tier applies its default INFO retention floor. Assign it
	// before Serve. Ordinary disk budgets still apply.
	KeepInfoMilestone func(context.Context, *identity.Peer, string) bool
}

func Listen(endpoint string, out logstore.Sink) (*Host, error) {
	if out == nil {
		return nil, errors.New("logging service: nil provider")
	}
	owner, err := user.Current()
	if err != nil {
		return nil, err
	}
	if owner.Uid == "" {
		return nil, errors.New("logging service: owner unavailable")
	}
	l, err := listen.ListenFramed(endpoint, listen.Program)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	seal, err := newApplicationSeal()
	if err != nil {
		cancel()
		l.Close()
		return nil, err
	}
	h := &Host{listener: listen.Sessions(l, listen.SessionOptions{MaxSessions: 64}), out: out, owner: owner.Uid, ctx: ctx, cancel: cancel, calls: listen.NewCallAdmission(64), observers: make(chan struct{}, 32), applicationSeal: seal}
	// Debug packages live in a temporary folder beside the retained history
	// (LOG-K5).
	if store, ok := out.(*logstore.FileSink); ok && store.ApplicationHistoryAvailable() {
		h.packages = newPackager(store.Path() + packageFolderSuffix)
	}
	return h, nil
}

func (h *Host) Close() error {
	var err error
	h.closeOnce.Do(func() {
		h.cancel()
		err = h.listener.Close()
		if h.packages != nil {
			h.packages.close()
		}
	})
	return err
}

// PackagesAvailable reports whether the host prepares debug packages
// (package@1): its store retains history.
func (h *Host) PackagesAvailable() bool { return h.packages != nil }

func (h *Host) Serve(ctx context.Context) error {
	h.lifecycle.Lock()
	if h.serving || h.ctx.Err() != nil {
		h.lifecycle.Unlock()
		return errors.New("logging service: host cannot serve twice or after close")
	}
	h.serving = true
	h.lifecycle.Unlock()
	stop := context.AfterFunc(ctx, func() { _ = h.Close() })
	defer stop()
	defer h.workers.Wait()
	defer func() {
		if h.OnStopped != nil {
			h.OnStopped()
		}
	}()
	defer h.Close()
	for {
		connection, err := h.listener.Accept()
		if err != nil {
			if h.ctx.Err() != nil || ctx.Err() != nil {
				return nil
			}
			return err
		}
		release, admitted := h.calls.Take(connection)
		if !admitted {
			continue
		}
		h.workers.Add(1)
		go func() {
			defer h.workers.Done()
			defer release()
			defer connection.Close()
			requestContext, cancel := context.WithCancel(h.ctx)
			defer cancel()
			call, err := listen.ReceiveFramed(requestContext, connection, listen.Program, 1<<20)
			if call != nil {
				defer call.Close()
			}
			if err == nil {
				h.lifecycle.Lock()
				policy := h.history
				applicationPolicy := h.applicationPolicy
				sources, sourcePolicy, protected := h.sources, h.sourcePolicy, h.protected
				h.lifecycle.Unlock()
				// Each permission check takes at most the caller's timeout_ms;
				// following the log keeps the call's context.
				check := callCheckTime(requestContext, call.Frame)
				policy, sourcePolicy, applicationPolicy = checkedHistory(check, policy), checkedSource(check, sourcePolicy), checkedApplication(check, applicationPolicy)
				keep := checkedMilestone(check, h.KeepInfoMilestone)
				handler := &receiver{out: h.out, call: call, owner: h.owner, observers: h.observers, history: policy, sources: sources, sourcePolicy: sourcePolicy, protected: protected, ctx: requestContext, applicationPolicy: applicationPolicy, applicationSeal: h.applicationSeal, onError: h.OnError, packages: h.packages, hostContext: h.ctx, keepInfoMilestone: keep}
				var name string
				name, err = wire.ServiceName(call.Frame)
				if err == nil {
					switch name {
					case "abstraction.logging/reader@1", "abstraction.logging/observer@1", "abstraction.logging/reader@2", "abstraction.logging/observer@2", "abstraction.logging/source-reader@1", "abstraction.logging/crash@1", "abstraction.logging/package@1", "abstraction.logging/view@1", wire.EndpointContract, "abstraction.facade/endpoint@2":
						var reply []byte
						reply, err = wire.ServeEndpointContext(listen.CallContext(call), call.Frame, "openabstractions", "",
							&wire.SinkDispatcher{Handler: handler},
							&wire.HistoryReaderDispatcher{Handler: handler},
							&wire.HistoryObserverDispatcher{Handler: handler},
							&wire.ApplicationHistoryReaderDispatcher{Handler: &applicationReceiver{handler}},
							&wire.ApplicationHistoryObserverDispatcher{Handler: &applicationReceiver{handler}},
							&wire.SourceReaderDispatcher{Handler: &sourceReceiver{receiver: handler}},
							&wire.CrashReporterDispatcher{Handler: crashReceiver{handler}},
							&wire.PackagerDispatcher{Handler: packageReceiver{handler}},
							&wire.ViewReaderDispatcher{Handler: viewReceiver{handler}})
						if err == nil {
							err = call.Reply(reply)
						}
					default:
						// A sink write is one-way: no reply, including for an unknown service.
						dispatch := wire.SinkDispatcher{Handler: handler}
						err = dispatch.WriteFrame(call.Frame)
					}
				}
			}
			if err != nil && h.OnError != nil && h.ctx.Err() == nil {
				h.OnError(err)
			}
		}()
	}
}

type receiver struct {
	out               logstore.Sink
	call              *listen.FramedCall
	owner             string
	observers         chan struct{}
	history           HistoryPolicy
	sources           *SourceService
	sourcePolicy      SourcePolicy
	protected         ProtectedSourceReads
	applicationPolicy ApplicationHistoryPolicy
	applicationSeal   cipher.AEAD
	ctx               context.Context
	onError           func(error)
	keepInfoMilestone func(context.Context, *identity.Peer, string) bool
	// packages holds the host's debug packages (package@1); hostContext
	// outlives the call and bounds a preparation.
	packages    *packager
	hostContext context.Context
}

// Legacy untyped constants remain source-compatible for Go callers. Service
// errors use the generated ServiceErrorCode members.
const (
	CodeForbidden         = "forbidden"
	CodePolicyUnavailable = "policy_unavailable"
)

// HistoryPolicy authorizes history reading and observation for the rechecked
// receiving peer, after same-account proof and before records are read or
// returned. It must honor ctx and be safe for concurrent calls. Wrap
// ErrHistoryPolicyUnavailable when the decision cannot be obtained; every other
// error is a refusal.
type HistoryPolicy func(context.Context, *identity.Peer) error

// ErrHistoryPolicyUnavailable distinguishes a failed decision lookup from refusal.
var ErrHistoryPolicyUnavailable = errors.New("logging service: history policy unavailable")

// EnableHistoryPolicy narrows history reading and observation to callers the
// policy authorizes. Configure it before Serve. Writes are unaffected.
func (h *Host) EnableHistoryPolicy(policy HistoryPolicy) error {
	h.lifecycle.Lock()
	defer h.lifecycle.Unlock()
	if h.serving || h.ctx.Err() != nil {
		return errors.New("logging service: configure history policy before Serve")
	}
	if policy == nil {
		return errors.New("logging service: explicit history policy required")
	}
	h.history = policy
	return nil
}

func (r *receiver) Write(value wire.Record) error {
	// The adapter converts between the generated client record and the existing
	// provider record; it does not replace either codec or copy wire field names.
	record, err := logstore.DecodeRecord(wire.Encode(&value))
	if err != nil {
		return fmt.Errorf("logging service: %w", err)
	}
	return r.admit(record)
}

// admit appends this service's observation of the proven caller to a record's
// chain and writes it under the caller's emitter.
func (r *receiver) admit(record logstore.Record) error {
	return r.admitAt(record, time.Time{})
}

// admitAt is admit for a record of something that happened at, before its
// arrival (LOG-S18): a store that keeps context persists the records from
// before at. A zero at is the arrival.
func (r *receiver) admitAt(record logstore.Record, at time.Time) error {
	observed, err := r.call.Peer()
	if err != nil {
		return err
	}
	path, err := observed.Path.AtLeast(listen.Program.Path)
	if err != nil {
		return err
	}
	user, err := observed.User.AtLeast(listen.Program.User)
	if err != nil {
		return err
	}
	process, err := observed.Process.AtLeast(listen.Program.Process)
	if err != nil {
		return err
	}
	peer := logstore.Attestation{By: "identity/" + runtime.GOOS, Verified: true,
		Exe: path, UID: logstore.Unknown, GID: logstore.Unknown, PID: process.PID}
	if user.Kind == "windows" {
		peer.User = user.SID
	} else {
		peer.UID, peer.GID = user.UID, user.GID
	}
	// Preserve the submitted provenance chain as claims and append this service's
	// own observation. Never promote a submitted 'verified' field to authority.
	attested := attest(cutRecord(record), peer)
	if out, ok := r.out.(logstore.AttributedSink); ok {
		if provider, owned := r.out.(applicationHistoryProvider); owned && provider.ApplicationHistoryAvailable() {
			subject, err := identity.SubjectOf(observed, listen.Program)
			if err != nil {
				return err
			}
			emitter := logstore.Emitter{Version: 1, Account: subject.Account, Program: subject.Program, Key: identity.ProgramKey(subject.Program)}
			if admitting, ok := r.out.(interface {
				AdmitInfoMilestone(logstore.Record, logstore.Emitter) error
			}); ok && at.IsZero() && attested.Level == logstore.LevelInfo &&
				r.keepInfoMilestone != nil && r.keepInfoMilestone(r.ctx, observed, attested.Msg) {
				return admitting.AdmitInfoMilestone(attested, emitter)
			}
			// An application's record goes through the store's admission:
			// a tiered store keeps it in memory first and persists by policy.
			if admitting, ok := r.out.(interface {
				AdmitAttributedAt(logstore.Record, logstore.Emitter, time.Time) error
			}); ok {
				return admitting.AdmitAttributedAt(attested, emitter, at)
			}
			if admitting, ok := r.out.(interface {
				AdmitAttributed(logstore.Record, logstore.Emitter) error
			}); ok {
				return admitting.AdmitAttributed(attested, emitter)
			}
			return out.WriteAttributed(attested, emitter)
		}
	}
	// The store redacts; any other sink gets the record redacted here
	// (LOG-S19).
	return r.out.Write(logstore.Redact(attested))
}

// attest appends what the platform established about the immediate peer as a
// new hop. Nothing is removed and nothing is rewritten; the caller's chain and
// attributes are copied. A record with no claim gets an explicit unattributed
// hop 0 rather than a refusal, so the line is kept [LOG-S3, LOG-S6] and says
// why it is unattributed [LOG-I1, LOG-I9, LOG-I12]. The stamp is the last hop
// of the result, and is the anchor to assess the record from.
func attest(rec logstore.Record, peer logstore.Attestation) logstore.Record {
	rec.Identity = append(logstore.Identity(nil), rec.Identity...)
	if len(rec.Identity) == 0 {
		attrs := make(map[string]string, len(rec.Attrs)+1)
		for k, v := range rec.Attrs {
			attrs[k] = v
		}
		rec.Identity = logstore.Identity{logstore.Unclaimed()}
		attrs[logstore.AttrWriterClaim] = "absent"
		rec.Attrs = attrs
	}
	stamp := peer
	stamp.Hop = len(rec.Identity)
	rec.Identity = append(rec.Identity, stamp)
	return rec
}

// recordTextBytes bounds the message and each attribute value of a record
// an application sends: logging.thrift's max_message_bytes, the cut every
// generated writer makes before a record leaves its process (architect
// ruling C1 of 2026-11-23 as amended by ruling 4(c) of 2026-11-24). The
// service cuts a record that arrives longer, and the bound limits
// redaction's work as well.
const recordTextBytes = int(wire.MaxMessageBytes)

// cutRecord cuts the message and each attribute value to recordTextBytes on
// a character boundary, keeping its head, and marks the record
// logging.truncated.
func cutRecord(r logstore.Record) logstore.Record {
	cut := false
	if len(r.Msg) > recordTextBytes {
		r.Msg, cut = cutUTF8(r.Msg, recordTextBytes), true
	}
	var attrs map[string]string
	for k, v := range r.Attrs {
		if len(v) <= recordTextBytes {
			continue
		}
		if attrs == nil {
			attrs = make(map[string]string, len(r.Attrs)+1)
			for key, value := range r.Attrs {
				attrs[key] = value
			}
		}
		attrs[k], cut = cutUTF8(v, recordTextBytes), true
	}
	if !cut {
		return r
	}
	if attrs == nil {
		attrs = make(map[string]string, len(r.Attrs)+1)
		for key, value := range r.Attrs {
			attrs[key] = value
		}
	}
	attrs["logging.truncated"] = "true"
	r.Attrs = attrs
	return r
}

// crashReceiver answers abstraction.logging/crash@1 (LOG-S18). The crashing
// process sends the raw texts its language gave it; the service stamps the
// time, builds the record at ERROR+4 and writes it under the proven caller,
// where the store persists the caller's records from before it (LOG-S16).
type crashReceiver struct{ *receiver }

func (r crashReceiver) Report(crash wire.Crash) (wire.CrashOutcome, error) {
	at := reportedCrashTime(crash.Time, time.Now())
	record := ObservedCrash{Kind: string(crash.Kind), Value: crash.Value, Stack: crash.Stack, Thread: crash.Thread, Source: "hook", At: at}.Record()
	claim := logstore.Attestation{By: logstore.BySelf, Hop: 0, Program: crash.Program, UID: logstore.Unknown, GID: logstore.Unknown, PID: logstore.Unknown}
	record.Identity = logstore.Identity{claim}
	if err := r.admitAt(record, at); err != nil {
		// The crashing caller ends either way; the host hears why
		// (LOG-S16: a logging failure never fails the writer).
		if r.onError != nil {
			r.onError(fmt.Errorf("crash report: %w", err))
		}
		return wire.CrashOutcomeUnavailable, nil
	}
	return wire.CrashOutcomeRecorded, nil
}

// reportedCrashWindow is how long before its arrival a crash@1 report's time
// may lie (LOG-S18).
const reportedCrashWindow = 24 * time.Hour

// reportedCrashTime is the time a crash@1 report gives when it lies within
// reportedCrashWindow before arrival and not after it; any other time, and an
// absent one, is zero, and the record carries the arrival time (LOG-S18).
func reportedCrashTime(text string, arrival time.Time) time.Time {
	if text == "" {
		return time.Time{}
	}
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil || at.After(arrival) || arrival.Sub(at) > reportedCrashWindow {
		return time.Time{}
	}
	return at
}

// HistoryAvailable describes the selected provider, independently of write readiness.
type historyReader interface {
	Read(string, int64, int64) (wire.Page, error)
}

func (h *Host) HistoryAvailable() bool {
	_, ok := h.out.(historyReader)
	return ok
}

func (r *receiver) authorizeHistory() error {
	peer, err := r.call.Peer()
	if err != nil {
		return &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller identity could not be rechecked"}
	}
	return r.authorizeHistoryFor(peer)
}

func (r *receiver) authorizeHistoryFor(peer *identity.Peer) error {
	_, verdict := identity.AdmitOwner(peer, identity.Need{User: listen.Program.User}, r.owner)
	switch verdict {
	case identity.OwnerAdmitted:
	case identity.OwnerIdentityRequired, identity.OwnerUnavailable:
		return &wire.ServiceError{Code: wire.ServiceErrorCodeIdentityRequired, Message: "kernel user identity required"}
	case identity.OwnerOtherAccount:
		return &wire.ServiceError{Code: wire.ServiceErrorCodeWrongUser, Message: "history belongs to another user"}
	default:
		return &wire.ServiceError{Code: wire.ServiceErrorCodeCallerUnavailable, Message: "caller identity could not be rechecked"}
	}
	// Every application's history is an operator read: a box never reads it,
	// whatever rule names it (LOG-B1).
	if _, boxed := identity.BoxSubjectOf(peer); boxed {
		return &wire.ServiceError{Code: wire.ServiceErrorCodeForbidden, Message: "history reading not permitted"}
	}
	if r.history == nil {
		return nil
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	err := r.history(ctx, peer)
	if err == nil && ctx.Err() == nil {
		return nil
	}
	if ctx.Err() != nil || errors.Is(err, ErrHistoryPolicyUnavailable) {
		return &wire.ServiceError{Code: wire.ServiceErrorCodePolicyUnavailable, Message: "history policy decision unavailable"}
	}
	return &wire.ServiceError{Code: wire.ServiceErrorCodeForbidden, Message: "history reading not permitted"}
}

func (r *receiver) Read(cursor string, maxRecords, maxBytes int64) (wire.Page, error) {
	if err := r.authorizeHistory(); err != nil {
		return wire.Page{}, err
	}
	if maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > 65536 {
		return wire.Page{Outcome: wire.PageOutcomeInvalidRequest, Records: []wire.Record{}, Next: cursor}, nil
	}
	if source, ok := r.out.(historyReader); ok {
		page, err := source.Read(cursor, maxRecords, maxBytes)
		if err != nil {
			return page, err
		}
		return r.withoutPrivate(page), nil
	}
	return wire.Page{Outcome: wire.PageOutcomeUnavailable, Records: []wire.Record{}, Next: cursor}, nil
}

// withoutPrivate applies LOG-P12 to a whole-history page, which names no
// emitter: private values reach only the person's own log viewer.
func (r *receiver) withoutPrivate(page wire.Page) wire.Page {
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	peer, err := r.call.Peer()
	if err != nil {
		peer = nil
	}
	private := r.privateReader(ctx, peer, "")
	for i := range page.Records {
		page.Records[i] = private.record(page.Records[i], "")
	}
	return page
}

func (r *receiver) Usage() (wire.HistoryUsageResult, error) {
	if err := r.authorizeHistory(); err != nil {
		return wire.HistoryUsageResult{}, err
	}
	result := wire.HistoryUsageResult{Outcome: wire.HistoryUsageOutcomeUnavailable}
	if source, ok := r.out.(interface {
		Usage() (wire.HistoryUsageResult, error)
	}); ok {
		var err error
		result, err = source.Usage()
		if err != nil {
			return wire.HistoryUsageResult{}, err
		}
	}
	if err := r.authorizeHistory(); err != nil {
		return wire.HistoryUsageResult{}, err
	}
	return result, nil
}

// ObservationAvailable reports native notification support for this provider.
func (h *Host) ObservationAvailable() bool { _, ok := h.out.(logstore.HistoryObserver); return ok }
func (r *receiver) Observe(cursor string, maxRecords, maxBytes, waitMS int64) (wire.Page, error) {
	if err := r.authorizeHistory(); err != nil {
		return wire.Page{}, err
	}
	refusal := func(outcome wire.PageOutcome) (wire.Page, error) {
		return wire.Page{Outcome: outcome, Records: []wire.Record{}, Next: cursor}, nil
	}
	if maxRecords < 1 || maxRecords > 256 || maxBytes < 1 || maxBytes > 65536 || waitMS < 0 || waitMS > 30000 {
		return refusal(wire.PageOutcomeInvalidRequest)
	}
	source, ok := r.out.(logstore.HistoryObserver)
	if !ok {
		return refusal(wire.PageOutcomeUnsupported)
	}
	// A source with its own gate bounds its waiters (WATCH-W2); the host
	// bound covers only a source that has none.
	if _, gated := r.out.(historyGated); !gated && waitMS > 0 {
		select {
		case r.observers <- struct{}{}:
			defer func() { <-r.observers }()
		default:
			return refusal(wire.PageOutcomeUnavailable)
		}
	}
	// A source that takes the recheck runs it after every read (WATCH-W4);
	// any other source is rechecked once after it returns.
	if rechecked, ok := r.out.(historyRechecked); ok {
		page, err := rechecked.ObserveRechecked(r.call.WaitContext(), cursor, maxRecords, maxBytes, waitMS, r.authorizeHistory)
		if err != nil {
			return page, err
		}
		return r.withoutPrivate(page), nil
	}
	page, err := source.ObserveContext(r.call.WaitContext(), cursor, maxRecords, maxBytes, waitMS)
	if err != nil {
		return wire.Page{}, err
	}
	if err = r.authorizeHistory(); err != nil {
		return wire.Page{}, err
	}
	return r.withoutPrivate(page), nil
}

// historyGated is a history source that waits on its own watch.Gate.
type historyGated interface{ HistoryGate() *watch.Gate }

// historyRechecked is a history source whose wait rechecks the caller's
// authority after every read.
type historyRechecked interface {
	ObserveRechecked(ctx context.Context, cursor string, maxRecords, maxBytes, waitMS int64, recheck func() error) (wire.Page, error)
}
