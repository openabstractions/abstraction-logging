package service

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	identity "github.com/openabstractions/abstraction-identity"
	"github.com/openabstractions/abstraction-identity/go/budget"

	wire "github.com/openabstractions/abstraction-logging/go/abstraction/logging"
	logstore "github.com/openabstractions/abstraction-logging/go/service/store"
)

// Debug packages (LOG-K1 to LOG-K6; architect ruling C2 of 2026-11-23 and
// decisions/RULING-2026-11-23-logging-package-view.md). The service prepares
// each package in the background into its own folder beside the history,
// keeps it package_kept_ms and serves it to the program and account that
// asked for it alone.

const (
	// Packages in preparation per caller and in all, and kept per caller and
	// in all. The person's own log viewer is never refused by the totals.
	packagePreparingPerCaller = 2
	packagePreparingTotal     = 4
	packageKeptPerCaller      = 4
	packageKeptTotal          = 16
	// packageRecordsMax and packageRecordBytesMax bound the OA records one
	// package holds, and packageNativeMax the rows of each native source.
	packageRecordsMax     = 200000
	packageRecordBytesMax = 256 << 20
	packageNativeMax      = 10000
	// packageCrashMembersMax bounds the crashes/ members; every crash is also
	// in records.ndjson.
	packageCrashMembersMax = 256
	// packageItemsMax and packageGapsMax bound the manifest's lists.
	packageItemsMax = 128
	packageGapsMax  = 32
	packageGapBytes = 512
	// packageBuildTimeout bounds one preparation.
	packageBuildTimeout = 10 * time.Minute
	// packageWaitMax bounds Read's wait for a package in preparation.
	packageWaitMax = 30 * time.Second
	// packageFolderSuffix names the folder beside the history.
	packageFolderSuffix = ".packages"
)

// packageFileName is every name the packager writes in its folder; the folder
// is swept of these names alone.
var packageFileName = regexp.MustCompile(`^[0-9a-f]{32}(\.zip|-[0-9]+\.tmp)$`)

type packageState int

const (
	packagePreparing packageState = iota
	packageReady
	packageFailed
)

type preparedPackage struct {
	account, caller string
	person          bool
	state           packageState
	path            string
	size            int64
	// done is closed when the preparation ends, at finished.
	done     chan struct{}
	finished time.Time
	expiry   *time.Timer
}

// packager holds the packages of one logging host.
type packager struct {
	mu       sync.Mutex
	folder   string
	packages map[string]*preparedPackage
	kept     time.Duration
}

func newPackager(folder string) *packager {
	p := &packager{folder: folder, packages: map[string]*preparedPackage{}, kept: time.Duration(wire.PackageKeptMs) * time.Millisecond}
	// Packages of an earlier run are unreachable: their ids lived in its
	// memory (LOG-K5).
	p.mu.Lock()
	p.sweepLocked()
	p.mu.Unlock()
	return p
}

// ensureFolderLocked makes the folder a plain directory of the service's
// own. A link or junction in its place is removed, never followed.
func (p *packager) ensureFolderLocked() error {
	info, err := os.Lstat(p.folder)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	case info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 || !info.IsDir():
		if err := os.Remove(p.folder); err != nil {
			return fmt.Errorf("logging service: package folder is not a plain folder: %w", err)
		}
	default:
		return nil
	}
	return os.Mkdir(p.folder, 0o700)
}

// sweepLocked removes the packager's own files that no kept package names.
func (p *packager) sweepLocked() {
	info, err := os.Lstat(p.folder)
	if err != nil || !info.IsDir() || info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
		return
	}
	entries, err := os.ReadDir(p.folder)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		// A package still known keeps its files, whatever its state.
		if !entry.Type().IsRegular() || !packageFileName.MatchString(name) || p.packages[name[:32]] != nil {
			continue
		}
		_ = os.Remove(filepath.Join(p.folder, name))
	}
}

// packagerOf returns the host's packager; nil when the store keeps no
// history.
func (r *receiver) packagerOf() *packager { return r.packages }

type packageReceiver struct{ *receiver }

func (r packageReceiver) Prepare(request wire.PackageRequest) (wire.PackagePreparation, error) {
	peer, account, caller, err := r.applicationPeer()
	if err != nil {
		return wire.PackagePreparation{}, err
	}
	if packageForbidden(peer) {
		return wire.PackagePreparation{Outcome: wire.PackageOutcomeForbidden}, nil
	}
	since, until, ok := packageWindow(request)
	if !ok || !validPackageRequest(request) {
		return wire.PackagePreparation{Outcome: wire.PackageOutcomeInvalid}, nil
	}
	p := r.packagerOf()
	_, history := r.out.(applicationHistoryProvider)
	if p == nil || !history || r.applicationPolicy.Check == nil || r.applicationPolicy.Fits == nil {
		return wire.PackagePreparation{Outcome: wire.PackageOutcomeUnavailable}, nil
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	person := r.memoryPersonAdmits(ctx, peer) == nil
	id, err := p.begin(account, caller, person)
	if err != nil {
		if errors.Is(err, errPackageBusy) {
			return wire.PackagePreparation{Outcome: wire.PackageOutcomeBusy}, nil
		}
		return wire.PackagePreparation{Outcome: wire.PackageOutcomeUnavailable}, nil
	}
	build := &packageBuild{receiver: r.receiver, peer: peer, account: account, caller: caller, person: person, request: request, since: since, until: until}
	parent := r.hostContext
	if parent == nil {
		parent = context.Background()
	}
	go func() {
		path, size := "", int64(0)
		err := errors.New("debug package: preparation stopped")
		defer func() {
			if v := recover(); v != nil {
				err = fmt.Errorf("debug package: preparation panicked: %v", v)
			}
			if err != nil && r.onError != nil {
				r.onError(err)
			}
			p.finish(id, path, size, err)
		}()
		ctx, cancel := budget.Within(parent, 0, packageBuildTimeout)
		defer cancel()
		path, size, err = build.write(ctx, p, id)
	}()
	return wire.PackagePreparation{Outcome: wire.PackageOutcomeAccepted, ID: id}, nil
}

func (r packageReceiver) Read(id string, offset, waitMS int64) (wire.PackageChunk, error) {
	_, account, caller, err := r.applicationPeer()
	if err != nil {
		return wire.PackageChunk{}, err
	}
	chunk := func(outcome wire.PackageReadOutcome, total int64) (wire.PackageChunk, error) {
		return wire.PackageChunk{Outcome: outcome, Offset: offset, Total: total, Data: []byte{}}, nil
	}
	if waitMS < 0 || time.Duration(waitMS)*time.Millisecond > packageWaitMax {
		return chunk(wire.PackageReadOutcomeInvalid, 0)
	}
	p := r.packagerOf()
	if p == nil {
		return chunk(wire.PackageReadOutcomeUnknown, 0)
	}
	p.mu.Lock()
	pkg := p.packages[id]
	p.mu.Unlock()
	// The requester binding: an id names nothing to another caller, and its
	// existence is never disclosed (ruling 2026-11-23, section 2).
	if pkg == nil || pkg.account != account || !sameProgram(pkg.caller, caller) {
		return chunk(wire.PackageReadOutcomeUnknown, 0)
	}
	if waitMS > 0 {
		ctx := r.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		timer := time.NewTimer(time.Duration(waitMS) * time.Millisecond)
		select {
		case <-pkg.done:
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	p.mu.Lock()
	state, path, size := pkg.state, pkg.path, pkg.size
	_, still := p.packages[id]
	p.mu.Unlock()
	switch {
	case !still:
		return chunk(wire.PackageReadOutcomeUnknown, 0)
	case state == packagePreparing:
		return chunk(wire.PackageReadOutcomePreparing, 0)
	case state == packageFailed:
		return chunk(wire.PackageReadOutcomeFailed, 0)
	case offset < 0 || offset > size:
		return chunk(wire.PackageReadOutcomeInvalid, size)
	}
	f, err := os.Open(path)
	if err != nil {
		return chunk(wire.PackageReadOutcomeUnavailable, size)
	}
	defer f.Close()
	data := make([]byte, min(wire.PackageChunkBytes, size-offset))
	n, err := f.ReadAt(data, offset)
	if err != nil && !errors.Is(err, io.EOF) || n != len(data) {
		return chunk(wire.PackageReadOutcomeUnavailable, size)
	}
	return wire.PackageChunk{Outcome: wire.PackageReadOutcomeData, Offset: offset, Total: size, Data: data, EOF: offset+int64(n) == size}, nil
}

// packageForbidden: a boxed program prepares no package (ruling 2026-11-23,
// section 2; LOG-B1).
func packageForbidden(peer *identity.Peer) bool {
	_, boxed := identity.BoxSubjectOf(peer)
	return boxed
}

func sameProgram(a, b string) bool {
	return identity.NormalizeSubjectProgram(a) == identity.NormalizeSubjectProgram(b)
}

// packageWindow reads the request's window: since before until, at most
// package_window_ms.
func packageWindow(request wire.PackageRequest) (time.Time, time.Time, bool) {
	since, err := time.Parse(time.RFC3339Nano, request.Since)
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	until, err := time.Parse(time.RFC3339Nano, request.Until)
	if err != nil || !since.Before(until) || until.Sub(since) > time.Duration(wire.PackageWindowMs)*time.Millisecond {
		return time.Time{}, time.Time{}, false
	}
	return since, until, true
}

// validPackageRequest: all_programs with no programs, or 1 to 32 valid
// programs, and fixed-form source ids.
func validPackageRequest(request wire.PackageRequest) bool {
	if request.AllPrograms != (len(request.Programs) == 0) || len(request.Programs) > 32 || len(request.Sources) > 8 {
		return false
	}
	for _, program := range request.Programs {
		if !identity.ValidCallerProgram(program) {
			return false
		}
	}
	for _, source := range request.Sources {
		if !sourceIDPattern.MatchString(source) {
			return false
		}
	}
	return true
}

var errPackageBusy = errors.New("logging service: packages in preparation")

func (p *packager) begin(account, caller string, person bool) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	id := hex.EncodeToString(b[:])
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sweepLocked()
	mine, minePreparing, preparing := 0, 0, 0
	oldest := ""
	for key, pkg := range p.packages {
		own := pkg.account == account && sameProgram(pkg.caller, caller)
		if own {
			mine++
			// The caller's oldest finished package makes room for a new one.
			if pkg.state != packagePreparing && (oldest == "" || pkg.finished.Before(p.packages[oldest].finished)) {
				oldest = key
			}
		}
		if pkg.state == packagePreparing {
			preparing++
			if own {
				minePreparing++
			}
		}
	}
	if minePreparing >= packagePreparingPerCaller || !person && preparing >= packagePreparingTotal {
		return "", errPackageBusy
	}
	if mine >= packageKeptPerCaller || !person && len(p.packages) >= packageKeptTotal {
		if oldest == "" {
			return "", errPackageBusy
		}
		p.dropLocked(oldest)
		if mine-1 >= packageKeptPerCaller || !person && len(p.packages) >= packageKeptTotal {
			return "", errPackageBusy
		}
	}
	if err := p.ensureFolderLocked(); err != nil {
		return "", err
	}
	p.packages[id] = &preparedPackage{account: account, caller: caller, person: person, state: packagePreparing, done: make(chan struct{})}
	return id, nil
}

// finish records a preparation's end and deletes its package package_kept_ms
// later.
func (p *packager) finish(id, path string, size int64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pkg := p.packages[id]
	if pkg == nil {
		if path != "" {
			_ = os.Remove(path)
		}
		return
	}
	if err != nil {
		pkg.state = packageFailed
		if path != "" {
			_ = os.Remove(path)
		}
	} else {
		pkg.state, pkg.path, pkg.size = packageReady, path, size
	}
	pkg.finished = time.Now()
	close(pkg.done)
	pkg.expiry = time.AfterFunc(p.kept, func() { p.expire(id) })
}

// dropLocked forgets a finished package now and removes its file.
func (p *packager) dropLocked(id string) {
	pkg := p.packages[id]
	if pkg == nil {
		return
	}
	delete(p.packages, id)
	if pkg.expiry != nil {
		pkg.expiry.Stop()
	}
	if pkg.path != "" {
		_ = os.Remove(pkg.path)
	}
}

// expire forgets a package and removes its file; a file a reader still holds
// open is removed by the next sweep.
func (p *packager) expire(id string) {
	p.mu.Lock()
	pkg := p.packages[id]
	delete(p.packages, id)
	p.mu.Unlock()
	if pkg != nil && pkg.path != "" {
		_ = os.Remove(pkg.path)
	}
}

// close deletes every package now.
func (p *packager) close() {
	p.mu.Lock()
	packages := p.packages
	p.packages = map[string]*preparedPackage{}
	p.mu.Unlock()
	for _, pkg := range packages {
		if pkg.expiry != nil {
			pkg.expiry.Stop()
		}
		if pkg.path != "" {
			_ = os.Remove(pkg.path)
		}
	}
}

// packageBuild is one preparation: its requester, request and window.
type packageBuild struct {
	*receiver
	peer            *identity.Peer
	account, caller string
	person          bool
	request         wire.PackageRequest
	since, until    time.Time

	// targets are the named programs the caller may read.
	targets     []wire.ApplicationLogResource
	targetItems []int
	// decided holds each emitter's decision for this package.
	decided     map[string]bool
	rows        []wire.ViewRow
	programs    []wire.PackageItem
	sourceItems []wire.PackageItem
	gaps        []string
	redactions  map[string]int64
	dropped     int64
	homes       []string
}

// candidate is an OA record in the window before its emitter is decided.
type candidate struct {
	record  wire.Record
	emitter logstore.Emitter
	tier    wire.ViewTier
}

func (b *packageBuild) write(ctx context.Context, p *packager, id string) (string, int64, error) {
	b.redactions = map[string]int64{"secret": 0, "private": 0, "home": 0}
	if home, err := os.UserHomeDir(); err == nil && len(home) > 3 {
		b.homes = []string{home}
		if escaped := strings.ReplaceAll(home, `\`, `\\`); escaped != home {
			b.homes = append(b.homes, escaped)
		}
	}
	if err := b.selectPrograms(ctx); err != nil {
		return "", 0, err
	}
	candidates, err := b.collect(ctx)
	if err != nil {
		return "", 0, err
	}
	b.admit(candidates)
	b.native(ctx)
	if b.dropped > 0 {
		b.gap(strconv.FormatInt(b.dropped, 10) + " records could not be redacted and were left out")
	}
	sort.SliceStable(b.rows, func(i, j int) bool { return b.rows[i].Record.Time < b.rows[j].Record.Time })
	return b.zip(p, id)
}

func (b *packageBuild) gap(text string) {
	if len(b.gaps) == packageGapsMax {
		b.gaps[packageGapsMax-1] = "more gaps are not listed"
		return
	}
	if len(text) > packageGapBytes {
		text = cutUTF8(text, packageGapBytes)
	}
	b.gaps = append(b.gaps, text)
}

// selectPrograms decides each named program from rights alone, before any
// record is looked at (ruling 2026-11-23, section 3): the caller's own
// program and the person's own log viewer read it, and every other program
// is decided as a one-app reader@2 Read. A program the caller may not read
// is listed as refused whether or not it wrote anything.
func (b *packageBuild) selectPrograms(ctx context.Context) error {
	for _, program := range b.request.Programs {
		target, err := logstore.PrepareApplicationResource(program)
		if err != nil {
			b.programs = append(b.programs, wire.PackageItem{Name: b.homeless(program), State: wire.PackageItemStateUnavailable})
			continue
		}
		item := wire.PackageItem{Name: b.homeless(target.Program), State: wire.PackageItemStateIncluded}
		if !b.person && !b.ownRecords(b.peer, target.Program, b.caller) {
			if _, err := b.applicationPolicy.Check(ctx, b.peer, ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionOneApp, Target: target}); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				item.State = wire.PackageItemStateRefused
			}
		}
		if item.State == wire.PackageItemStateIncluded {
			b.targets = append(b.targets, target)
			b.targetItems = append(b.targetItems, len(b.programs))
		}
		b.programs = append(b.programs, item)
	}
	return nil
}

// targetOf is the index of the named target an emitter belongs to; -1 when
// none, and 0 for every emitter under all_programs.
func (b *packageBuild) targetOf(emitter logstore.Emitter) int {
	if b.request.AllPrograms {
		return 0
	}
	resource := emitter.Resource()
	for i, target := range b.targets {
		if logstore.SameApplicationResource(target, resource) {
			return i
		}
	}
	return -1
}

// collect reads the OA records of the selection in the window: retained
// history from its position at since, then the memory rings' records that
// stayed in memory, within the record and byte budgets.
func (b *packageBuild) collect(ctx context.Context) ([]candidate, error) {
	var out []candidate
	if !b.request.AllPrograms && len(b.targets) == 0 {
		return nil, nil
	}
	var used int64
	full := false
	keep := func(record wire.Record, emitter *logstore.Emitter, tier wire.ViewTier) bool {
		if emitter == nil || emitter.Account != b.account {
			return true
		}
		target := b.targetOf(*emitter)
		if target < 0 {
			return true
		}
		at, err := time.Parse(time.RFC3339Nano, record.Time)
		if err != nil || at.Before(b.since) || at.After(b.until) {
			return true
		}
		// A record the caller may not read never counts against the budget.
		if !b.allowedEmitter(ctx, *emitter, target) {
			return true
		}
		size := recordSize(record)
		if len(out) == packageRecordsMax || used+size > packageRecordBytesMax {
			full = true
			return false
		}
		used += size
		out = append(out, candidate{record: record, emitter: *emitter, tier: tier})
		return true
	}
	if err := flushQueued(b.out); err != nil {
		b.gap(err.Error())
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	provider := b.out.(applicationHistoryProvider)
	cursor := ""
	positioned := true
	afterGap := func() {
		clear(b.decided)
		b.person = b.person && b.memoryPersonAdmits(ctx, b.peer) == nil
	}
	if seeker, ok := b.out.(historySeeker); ok {
		position, outcome := seeker.SeekApplicationHistory(b.since)
		if outcome == wire.PageOutcomePage || outcome == wire.PageOutcomeGap && position != "" {
			cursor = position
		} else {
			b.gap("history: " + outcome.String())
			if outcome == wire.PageOutcomeGap {
				afterGap()
			}
			positioned = false
		}
	}
	inGap := false
disk:
	for positioned {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		scan, err := provider.ScanApplicationHistory(cursor)
		if err != nil {
			return nil, err
		}
		if scan.Outcome == wire.PageOutcomeGap {
			if !inGap {
				b.gap("history: " + scan.Outcome.String())
			}
			inGap = true
			afterGap()
			if !historySkipForward(scan, cursor) {
				break
			}
			cursor = scan.SkipTo
			continue
		}
		if scan.Outcome != wire.PageOutcomePage {
			b.gap("history: " + scan.Outcome.String())
			break
		}
		for _, row := range scan.Rows {
			if !row.InvalidEmitter && !keep(row.Record, row.Emitter, wire.ViewTierDisk) {
				break disk
			}
		}
		if scan.AtEnd || scan.Next == cursor {
			break
		}
		inGap = false
		cursor = scan.Next
	}
	if memory, ok := b.out.(memoryHistoryProvider); ok && memory.MemoryAvailable() && !full {
		var after uint64
	memory:
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			page := memory.ReadMemory(logstore.MemoryQuery{After: after, MemoryOnly: true, Limit: 256})
			for _, record := range page.Records {
				emitter := record.Emitter
				if !keep(record.Record, &emitter, wire.ViewTierMemory) {
					break memory
				}
			}
			if len(page.MissedFrom) > 0 {
				b.gap("memory: records left memory while the package was read")
			}
			if page.AtEnd || page.Next == after {
				break
			}
			after = page.Next
		}
	}
	if full {
		b.gap(fmt.Sprintf("records: the window holds more than %d records or %d MiB; the earliest are in the package", packageRecordsMax, packageRecordBytesMax>>20))
	}
	return out, nil
}

// recordSize estimates a record's encoded bytes.
func recordSize(r wire.Record) int64 {
	n := int64(96 + len(r.Msg) + len(r.Job))
	for k, v := range r.Attrs {
		n += int64(len(k) + len(v) + 8)
	}
	for _, hop := range r.Identity {
		n += int64(64 + len(hop.Program) + len(hop.Exe) + len(hop.User) + len(hop.Host))
	}
	return n
}

// allowedEmitter decides an emitter once per package, as reader@2 decides
// it: the caller's own program and the person's own log viewer read it, and
// every other emitter by application-log@1 with its blocks under the
// selection, all programs or the named program target.
func (b *packageBuild) allowedEmitter(ctx context.Context, emitter logstore.Emitter, target int) bool {
	resource := emitter.Resource()
	key := string(logstore.EncodeApplicationResource(resource))
	if allowed, ok := b.decided[key]; ok {
		return allowed
	}
	allowed := b.person && b.personReadsResource(ctx, b.peer, resource) || b.ownRecords(b.peer, resource.Program, b.caller)
	if !allowed {
		query := ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionAllApps, Emitters: []wire.ApplicationLogResource{resource}}
		if !b.request.AllPrograms {
			query = ApplicationHistoryQuery{Selection: wire.ApplicationLogSelectionOneApp, Target: b.targets[target], Emitters: []wire.ApplicationLogResource{resource}}
		}
		if b.applicationPolicy.Fits(b.peer, query) {
			decided, err := b.applicationPolicy.Check(ctx, b.peer, query)
			allowed = err == nil && len(decided) == 1 && decided[0]
		}
	}
	if b.decided == nil {
		b.decided = map[string]bool{}
	}
	b.decided[key] = allowed
	return allowed
}

// admit turns the collected records, every one of an emitter the caller may
// read, into rows. Under all_programs a program the caller may not read was
// never collected, so it is neither listed nor counted (ruling 2026-11-23,
// section 3).
func (b *packageBuild) admit(candidates []candidate) {
	type group struct {
		resource wire.ApplicationLogResource
		target   int
		count    int64
	}
	groups := map[string]*group{}
	var order []string
	for _, c := range candidates {
		resource := c.emitter.Resource()
		key := string(logstore.EncodeApplicationResource(resource))
		g := groups[key]
		if g == nil {
			g = &group{resource: resource, target: b.targetOf(c.emitter)}
			groups[key] = g
			order = append(order, key)
		}
		if row, ok := b.row(c); ok {
			b.rows = append(b.rows, row)
			g.count++
		}
	}
	sort.Slice(order, func(i, j int) bool { return groups[order[i]].resource.Program < groups[order[j]].resource.Program })
	for _, key := range order {
		g := groups[key]
		if !b.request.AllPrograms {
			b.programs[b.targetItems[g.target]].Count += g.count
			continue
		}
		if len(b.programs) == packageItemsMax {
			b.gap("programs: more than " + strconv.Itoa(packageItemsMax) + " programs; their records are in the package")
			break
		}
		b.programs = append(b.programs, wire.PackageItem{Name: b.homeless(g.resource.Program), State: wire.PackageItemStateIncluded, Count: g.count})
	}
}

// redactRecord applies the service's catalogue again (LOG-K4) and counts each
// newly replaced key. ok is false when the record could not be redacted.
func (b *packageBuild) redactRecord(record wire.Record) (wire.Record, bool) {
	decoded, err := logstore.DecodeRecord(wire.Encode(&record))
	if err != nil {
		return record, false
	}
	before := map[string]bool{}
	for _, key := range strings.Split(decoded.Attrs[logstore.AttrRedacted], ",") {
		before[key] = true
	}
	redacted := logstore.Redact(decoded)
	for _, key := range strings.Split(redacted.Attrs[logstore.AttrRedacted], ",") {
		if key != "" && !before[key] {
			b.redactions["secret"]++
		}
	}
	encoded, err := redacted.Encode()
	if err != nil {
		return record, false
	}
	again, err := wire.Decode(encoded)
	if err != nil {
		return record, false
	}
	return *again, true
}

// row is an OA record as the package holds it: redacted again, private
// values kept only for their emitter or for the person who asked, and the
// account's home folder written as ~ (LOG-K4). A record that cannot be
// redacted is left out.
func (b *packageBuild) row(c candidate) (wire.ViewRow, bool) {
	record, ok := b.redactRecord(c.record)
	if !ok {
		b.dropped++
		return wire.ViewRow{}, false
	}
	keepPrivate := b.ownRecords(b.peer, c.emitter.Program, b.caller) || b.person && b.request.PrivateValues
	if len(record.Attrs) > 0 {
		attrs := make(map[string]string, len(record.Attrs))
		for k, v := range record.Attrs {
			if logstore.PrivateAttr(k) && !keepPrivate {
				b.redactions["private"]++
				continue
			}
			attrs[k] = b.homeless(v)
		}
		record.Attrs = attrs
	}
	record.Msg = b.homeless(record.Msg)
	record.Job = b.homeless(record.Job)
	if len(record.Identity) > 0 {
		hops := append([]wire.Attestation(nil), record.Identity...)
		for i := range hops {
			hops[i].Program = b.homeless(hops[i].Program)
			hops[i].Host = b.homeless(hops[i].Host)
			hops[i].User = b.homeless(hops[i].User)
			hops[i].Exe = b.homeless(hops[i].Exe)
		}
		record.Identity = hops
	}
	return wire.ViewRow{Source: "oa", Record: record, Tier: c.tier, Program: b.homeless(c.emitter.Program)}, true
}

// homeless writes the account's home folder in s as ~, also in its
// JSON-escaped spelling, counting each.
func (b *packageBuild) homeless(s string) string {
	for _, home := range b.homes {
		if len(s) < len(home) {
			continue
		}
		var n int
		n, s = replaceFolder(s, home)
		b.redactions["home"] += int64(n)
	}
	return s
}

// replaceFolder replaces each occurrence of folder in s with ~. On Windows
// ASCII letters match in either case and / matches \; the comparison copy
// keeps every byte's position, so its indexes are indexes into s.
func replaceFolder(s, folder string) (int, string) {
	if runtime.GOOS != "windows" {
		n := strings.Count(s, folder)
		return n, strings.ReplaceAll(s, folder, "~")
	}
	fold := func(v string) string {
		out := []byte(v)
		for i, c := range out {
			switch {
			case c >= 'A' && c <= 'Z':
				out[i] = c + 'a' - 'A'
			case c == '/':
				out[i] = '\\'
			}
		}
		return string(out)
	}
	lower, want := fold(s), fold(folder)
	var out strings.Builder
	n, last := 0, 0
	for {
		i := strings.Index(lower[last:], want)
		if i < 0 {
			break
		}
		out.WriteString(s[last : last+i])
		out.WriteString("~")
		last += i + len(want)
		n++
	}
	if n == 0 {
		return 0, s
	}
	out.WriteString(s[last:])
	return n, out.String()
}

// native reads each named native source's excerpt under its own right: the
// person's own log viewer reads every source except Windows security, which
// stays under its own right (ruling 2026-11-23, section 3).
func (b *packageBuild) native(ctx context.Context) {
	for _, id := range b.request.Sources {
		item := wire.PackageItem{Name: id, State: wire.PackageItemStateUnavailable}
		var adapter SourceAdapter
		if b.sources != nil {
			adapter = b.sources.adapters[id]
		}
		reader, windowed := adapter.(windowReader)
		decide := func() error {
			if b.person && id != ProtectedSourceID {
				return nil
			}
			return b.sourcePolicy(ctx, b.peer, SourceReadAction, SourceReadResource(id))
		}
		switch {
		case b.sourcePolicy == nil:
		case decide() != nil:
			item.State = wire.PackageItemStateRefused
		case adapter == nil || !windowed:
		default:
			// Newest first: a cut window keeps the end, nearest the trouble.
			entries, cut, err := reader.readWindow(ctx, b.since, b.until, true, packageNativeMax)
			if err != nil {
				b.gap(id + ": " + nativeGap(err))
				break
			}
			switch {
			case len(entries) == packageNativeMax:
				b.gap(id + ": more than " + strconv.Itoa(packageNativeMax) + " rows; the newest are in the package")
			case cut:
				b.gap(nativeCutGap(id, entries))
			}
			item.State = wire.PackageItemStateIncluded
			for _, entry := range entries {
				record, ok := b.redactRecord(entry.Record)
				if !ok {
					b.dropped++
					continue
				}
				record.Msg = b.homeless(record.Msg)
				for k, v := range record.Attrs {
					record.Attrs[k] = b.homeless(v)
				}
				producer := entry.Producer
				if producer != nil {
					claim := *producer
					claim.Provider = b.homeless(claim.Provider)
					claim.Program = b.homeless(claim.Program)
					claim.Exe = b.homeless(claim.Exe)
					claim.User = b.homeless(claim.User)
					producer = &claim
				}
				record.Level = nativeViewLevel(id, record.Level)
				b.rows = append(b.rows, wire.ViewRow{Source: id, Record: record, Producer: producer, Tier: wire.ViewTierNative})
				item.Count++
			}
		}
		b.sourceItems = append(b.sourceItems, item)
	}
}

// nativeCutGap is the gap of a source whose reader's size bound ended the
// window early: the newest rows are in the package, back to the oldest one
// read.
func nativeCutGap(id string, entries []SourceEntry) string {
	text := id + ": the window is larger than the system log reader's size limit; the newest " + strconv.Itoa(len(entries)) + " rows are in the package"
	if len(entries) > 0 {
		if oldest := entries[len(entries)-1].Record.Time; oldest != "" {
			text += ", back to " + oldest
		}
	}
	return text
}

func nativeGap(err error) string {
	if errors.Is(err, ErrSourcePermissionDenied) {
		return "the operating system refused the read"
	}
	return "unavailable"
}

// zip writes the package: records.ndjson, one crashes/ member per crash
// record, and manifest.json with the SHA-256 of every other member (LOG-K2).
func (b *packageBuild) zip(p *packager, id string) (string, int64, error) {
	p.mu.Lock()
	err := p.ensureFolderLocked()
	p.mu.Unlock()
	if err != nil {
		return "", 0, err
	}
	tmp, err := os.CreateTemp(p.folder, id+"-*.tmp")
	if err != nil {
		return "", 0, err
	}
	keep := false
	defer func() {
		if !keep {
			tmp.Close()
			os.Remove(tmp.Name())
		}
	}()
	z := zip.NewWriter(tmp)
	var members []wire.PackageMember
	member := func(name string, write func(io.Writer) error) error {
		w, err := z.CreateHeader(&zip.FileHeader{Name: name, Method: zip.Deflate, Modified: time.Now().UTC()})
		if err != nil {
			return err
		}
		h := sha256.New()
		counter := &countingWriter{w: io.MultiWriter(w, h)}
		if err := write(counter); err != nil {
			return err
		}
		members = append(members, wire.PackageMember{Name: name, Size: counter.n, SHA256: hexSum(h)})
		return nil
	}
	counts := map[string]int64{"records": 0, "crashes": 0, "context": 0, "native": 0}
	if err := member("records.ndjson", func(w io.Writer) error {
		for i := range b.rows {
			if _, err := w.Write(encodeViewRow(&b.rows[i])); err != nil {
				return err
			}
			if b.rows[i].Tier == wire.ViewTierNative {
				counts["native"]++
				continue
			}
			counts["records"]++
			if b.rows[i].Record.Attrs[logstore.AttrContext] != "" {
				counts["context"]++
			}
		}
		return nil
	}); err != nil {
		return "", 0, err
	}
	for i := range b.rows {
		row := &b.rows[i]
		if row.Tier == wire.ViewTierNative || row.Record.Msg != "crash" || row.Record.Level < wire.CrashLevel {
			continue
		}
		counts["crashes"]++
		if counts["crashes"] > packageCrashMembersMax {
			continue
		}
		name := fmt.Sprintf("crashes/%04d.json", counts["crashes"])
		if err := member(name, func(w io.Writer) error { _, err := w.Write(encodeViewRow(row)); return err }); err != nil {
			return "", 0, err
		}
	}
	if counts["crashes"] > packageCrashMembersMax {
		b.gap(fmt.Sprintf("crashes: more than %d; the rest are in records.ndjson", packageCrashMembersMax))
	}
	programs := nonNil(b.programs)
	if len(programs) > packageItemsMax {
		programs = programs[:packageItemsMax]
	}
	manifest := wire.PackageManifest{
		Format: wire.PackageFormat, Version: wire.PackageFormatVersion,
		Since: b.since.UTC().Format(time.RFC3339Nano), Until: b.until.UTC().Format(time.RFC3339Nano), Prepared: time.Now().UTC().Format(time.RFC3339Nano),
		RuntimeVersion: runtimeVersion(), OS: runtime.GOOS + "/" + runtime.GOARCH,
		Programs: programs, Sources: nonNil(b.sourceItems), Counts: countList(counts), Gaps: nonNilStrings(b.gaps),
		Redactions: countList(b.redactions), Members: members,
	}
	w, err := z.CreateHeader(&zip.FileHeader{Name: "manifest.json", Method: zip.Deflate, Modified: time.Now().UTC()})
	if err != nil {
		return "", 0, err
	}
	if _, err := w.Write(wire.EncodePackageManifest(&manifest)); err != nil {
		return "", 0, err
	}
	if err := z.Close(); err != nil {
		return "", 0, err
	}
	if err := tmp.Close(); err != nil {
		return "", 0, err
	}
	path := filepath.Join(p.folder, id+".zip")
	if err := os.Rename(tmp.Name(), path); err != nil {
		return "", 0, err
	}
	keep = true
	info, err := os.Stat(path)
	if err != nil {
		os.Remove(path)
		return "", 0, err
	}
	return path, info.Size(), nil
}

// encodeViewRow is one records.ndjson line: the generated ViewRow JSON on
// one line. A row the codec refuses becomes a row saying so, never a lost
// line.
func encodeViewRow(row *wire.ViewRow) (out []byte) {
	defer func() {
		if recover() != nil {
			placeholder := wire.ViewRow{Source: row.Source, Tier: row.Tier, Record: wire.Record{Schema: 1, Time: row.Record.Time, Level: row.Record.Level, Msg: "a record the package could not encode"}}
			out = oneLine(wire.EncodeViewRow(&placeholder))
		}
	}()
	if row.Source == "" {
		row.Source = "oa"
	}
	if len(row.Program) > 1024 {
		row.Program = cutUTF8(row.Program, 1024)
	}
	return oneLine(wire.EncodeViewRow(row))
}

// oneLine removes the generated encoding's indentation; the bytes of every
// value stay as the codec wrote them.
func oneLine(encoded []byte) []byte {
	var b bytes.Buffer
	if err := json.Compact(&b, encoded); err != nil {
		return encoded
	}
	return append(b.Bytes(), '\n')
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func hexSum(h hash.Hash) string { return hex.EncodeToString(h.Sum(nil)) }

func countList(m map[string]int64) []wire.PackageCount {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]wire.PackageCount, 0, len(keys))
	for _, k := range keys {
		out = append(out, wire.PackageCount{Kind: k, Count: m[k]})
	}
	return out
}

func nonNil(items []wire.PackageItem) []wire.PackageItem {
	if items == nil {
		return []wire.PackageItem{}
	}
	return items
}

func nonNilStrings(items []string) []string {
	if items == nil {
		return []string{}
	}
	for i, item := range items {
		if !utf8.ValidString(item) {
			items[i] = strings.ToValidUTF8(item, "?")
		}
	}
	return items
}

// runtimeVersion is the running program's module version, or its VCS
// revision, as the Go toolchain recorded them.
func runtimeVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" && setting.Value != "" {
			return setting.Value
		}
	}
	return "devel"
}
