package store

import (
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	identity "github.com/openabstractions/abstraction-identity"
)

// TierPolicy is the memory-first persistence policy of a tiered store
// (designs/0.9.0/logging.md §3.2; rulings 2026-11-22, Logging). Every record an
// application writes enters that application's memory ring. Records at or
// above the keep level are persisted after repeat collapse, a per-application
// rate limit, a per-application quota and daily write budgets. Records the
// policy keeps in memory only are counted, and the counts are persisted as
// summary records. Zero fields take the defaults below.
type TierPolicy struct {
	// KeepLevel is the lowest level persisted by default: WARN.
	KeepLevel *Level
	// RingPerApplication and RingTotal bound the memory rings: 1 MiB and 64 MiB.
	RingPerApplication, RingTotal int64
	// CollapseWindow closes a repeat group after this long without a repeat
	// (10 s). CollapseFlush writes an open group's count at least this often
	// (1 min), so a crash loses at most that much of a count.
	CollapseWindow, CollapseFlush time.Duration
	// Rate and Burst are the per-application token bucket, in records per
	// second: 50 and 1,000. ERROR and above use a second bucket of the same size.
	Rate, Burst float64
	// ApplicationQuota bounds one application's persisted history in on-disk bytes:
	// 256 MiB, or a tenth of logs_max_use when that is smaller.
	ApplicationQuota int64
	// ApplicationDailyBudget bounds the on-disk bytes one application causes per UTC
	// day (512 MiB); DailyBudget bounds the store's application records (2 GiB).
	ApplicationDailyBudget, DailyBudget int64
	// BatchBytes and BatchInterval bound one batched append: 256 KiB or 1 s.
	BatchBytes    int
	BatchInterval time.Duration
	// SegmentBytes is the uncompressed size at which a segment is sealed: 4 MiB.
	SegmentBytes int64
	// ContextWindow and ContextRecords bound the records persisted from the
	// ring before an ERROR: 30 s and 256 records.
	ContextWindow  time.Duration
	ContextRecords int
	// LimitedNotice is how often a limited application gets a summary record
	// (1 min); BudgetNotice is the same for an exhausted daily budget (1 h).
	LimitedNotice, BudgetNotice time.Duration
	// LevelNotice is how often an application whose records stay in memory by
	// level gets a summary record, when at least LevelNoticeMin records did
	// (1 h, 1,000 records).
	LevelNotice    time.Duration
	LevelNoticeMin int64
	// Now is the clock. Tests supply their own.
	Now func() time.Time
	// Report receives store failures. Logging never fails the writer.
	Report func(error)
}

// Reserved attributes of the records the tiered store writes (ruling A4).
const (
	AttrRepeatCount    = "logging.repeat.count"
	AttrRepeatFirst    = "logging.repeat.first"
	AttrRepeatLast     = "logging.repeat.last"
	AttrLimitedDropped = "logging.limited.dropped"
	AttrLimitedReason  = "logging.limited.reason"
	AttrLimitedTop     = "logging.limited.top."
	AttrContext        = "logging.context"
	// AttrContextAnchor names the ERROR a context record was persisted for:
	// that ERROR's position in the runtime's memory sequence (LOG-S16).
	AttrContextAnchor = "logging.context.anchor"
)

// Values of AttrContext (LOG-S16, ruling C4 of 2026-11-23).
const (
	contextBeforeError = "before_error"
	contextAfterError  = "after_error"
	contextOther       = "context_other"
)

// The bounds of an ERROR's context beyond ContextWindow and ContextRecords
// (ruling C4 of 2026-11-23): the application's records for 10 s after it, at
// most 128; one further ERROR in that window extends it once, to at most 30 s
// after the first; at most 64 records from each other program that served the
// application in the window; at most 512 context records per ERROR.
const (
	contextAfterWindow  = 10 * time.Second
	contextAfterRecords = 128
	contextAfterLongest = 30 * time.Second
	contextOtherRecords = 64
	contextRecordsMax   = 512
)

func (p TierPolicy) resolved(maxUse int64, bounded bool) TierPolicy {
	if p.KeepLevel == nil {
		warn := LevelWarn
		p.KeepLevel = &warn
	}
	def64 := func(v *int64, d int64) {
		if *v <= 0 {
			*v = d
		}
	}
	defDur := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	def64(&p.RingPerApplication, 1<<20)
	def64(&p.RingTotal, 64<<20)
	defDur(&p.CollapseWindow, 10*time.Second)
	defDur(&p.CollapseFlush, time.Minute)
	if p.Rate <= 0 {
		p.Rate = 50
	}
	if p.Burst <= 0 {
		p.Burst = 1000
	}
	if p.ApplicationQuota <= 0 {
		p.ApplicationQuota = 256 << 20
		if bounded && maxUse/10 < p.ApplicationQuota {
			p.ApplicationQuota = max(maxUse/10, 1)
		}
	}
	def64(&p.ApplicationDailyBudget, 512<<20)
	def64(&p.DailyBudget, 2<<30)
	if p.BatchBytes <= 0 {
		p.BatchBytes = 256 << 10
	}
	defDur(&p.BatchInterval, time.Second)
	def64(&p.SegmentBytes, 4<<20)
	if bounded && maxUse > 0 {
		// A segment is the unit retention removes; several fit the bound.
		p.SegmentBytes = max(min(p.SegmentBytes, maxUse/4), 4096)
	}
	// An application's rows in the active segment alone stay within its quota.
	p.SegmentBytes = max(min(p.SegmentBytes, p.ApplicationQuota), 4096)
	defDur(&p.ContextWindow, 30*time.Second)
	if p.ContextRecords <= 0 {
		p.ContextRecords = 256
	}
	defDur(&p.LimitedNotice, time.Minute)
	defDur(&p.BudgetNotice, time.Hour)
	defDur(&p.LevelNotice, time.Hour)
	if p.LevelNoticeMin <= 0 {
		p.LevelNoticeMin = 1000
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	return p
}

// tierRow is one row the engine hands the store: an application record, a
// collapsed count or a summary. reserved is the estimate charged against the
// application's budget until the store reports what it wrote.
type tierRow struct {
	record   Record
	emitter  Emitter
	reserved int64
	// charge is the program whose budget the row counts on when it differs
	// from the emitter's: another program's record persisted as an ERROR's
	// context counts on the erroring application (ruling C4).
	charge string
	// seq is the ring position of a context row's record.
	seq uint64
}

// budgetProgram is the program the row's bytes are charged to.
func (r tierRow) budgetProgram() string {
	if r.charge != "" {
		return r.charge
	}
	return r.emitter.Program
}

// errorWindow is the pending window after an application's ERROR, in which
// its records and those of the programs that served it persist as context.
type errorWindow struct {
	app      *appTier
	anchor   string
	first    time.Time
	until    time.Time
	extended bool
	// linked holds the other programs whose records persist in the window,
	// and others counts each one's context records for this ERROR.
	linked map[string]bool
	others map[string]int
	own    int
	total  int
}

type ringEntry struct {
	record    Record
	emitter   Emitter
	at        time.Time
	size      int64
	persisted bool
	// seq orders every ring entry of the engine, across applications.
	seq uint64
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

func (b *tokenBucket) take(now time.Time, rate, burst float64) bool {
	if b.last.IsZero() {
		b.tokens, b.last = burst, now
	}
	if dt := now.Sub(b.last).Seconds(); dt > 0 {
		b.tokens = min(burst, b.tokens+dt*rate)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

type collapseGroup struct {
	key          string
	count        int64
	first, last  time.Time
	windowEnd    time.Time
	flushAt      time.Time
	lastRecord   Record
	created      int64
	collapsedAll int64
}

type appTier struct {
	emitter   Emitter
	ring      []ringEntry
	ringBytes int64
	keep      *Level

	groups  map[string]*collapseGroup
	created int64

	normal, errors tokenBucket

	written, pending int64
	overQuota        bool

	limited        map[string]int64
	limitedPattern map[string]int64
	limitedSince   time.Time
	budgetNoticeAt time.Time
	noticeAt       time.Time

	levelOnly     int64
	levelPattern  map[string]int64
	levelNoticeAt time.Time

	contextMark time.Time
	// after is the open window after the application's latest ERROR.
	after *errorWindow

	// lostThrough is the seq of the newest entry the ring gave up.
	lostThrough uint64

	admitted, memoryOnly, collapsed int64
}

type tierEngine struct {
	mu   sync.Mutex
	p    TierPolicy
	apps map[string]*appTier
	// rates holds the shared rate buckets of each app's boxes, by box:<app>.
	rates     map[string]*appTier
	ringTotal int64
	day       string
	written   int64 // application rows written today, all applications
	// seq is the newest ring entry's sequence number; instance names this
	// engine's sequence for readers' cursors.
	seq      uint64
	instance string
	// served records, per application program, when each other program last
	// served it: the program a trusted writer's record about the application
	// names as having served the call, and that writer itself (the runtime).
	served map[string]map[string]time.Time
	// writers holds the trusted in-process writers of records about callers.
	writers map[string]bool
	// windows holds the open error windows.
	windows []*errorWindow
}

func newTierEngine(p TierPolicy) *tierEngine {
	return &tierEngine{p: p, apps: map[string]*appTier{}, rates: map[string]*appTier{}, day: p.Now().UTC().Format(time.DateOnly), instance: newRingInstance(),
		served: map[string]map[string]time.Time{}, writers: map[string]bool{}}
}

func (e *tierEngine) app(em Emitter) *appTier {
	a := e.apps[em.Program]
	if a == nil {
		a = &appTier{emitter: em, groups: map[string]*collapseGroup{}, limited: map[string]int64{}, limitedPattern: map[string]int64{}, levelPattern: map[string]int64{}}
		e.apps[em.Program] = a
	}
	a.emitter = em
	return a
}

func (e *tierEngine) rollLocked(now time.Time) {
	if day := now.UTC().Format(time.DateOnly); day != e.day {
		e.day = day
		e.written = 0
		for _, a := range e.apps {
			a.written = 0
		}
	}
}

func (e *tierEngine) keepLevel(a *appTier) Level {
	if a.keep != nil {
		return *a.keep
	}
	return *e.p.KeepLevel
}

// admit applies the policy to one application record and returns the rows
// to persist now.
func (e *tierEngine) admit(r Record, em Emitter) []tierRow {
	return e.admitAt(r, em, time.Time{}, false)
}

// admitAt is admit for a record of something that happened at, before its
// arrival: an ERROR's context from before it is the records that arrived
// before at (LOG-S18, a crash reported at a later start). A zero or later at
// is the arrival.
func (e *tierEngine) admitAt(r Record, em Emitter, at time.Time, milestone bool) []tierRow {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.p.Now()
	until := now
	if !at.IsZero() && at.Before(now) {
		until = at
	}
	e.rollLocked(now)
	a := e.app(em)
	a.admitted++
	e.pushRingLocked(a, r, now)
	e.linkLocked(em, now)
	var out []tierRow
	if r.Level < e.keepLevel(a) && !milestone {
		if row, ok := e.windowRowLocked(a, r, now); ok {
			return []tierRow{row}
		}
		a.memoryOnly++
		a.levelOnly++
		countPattern(a.levelPattern, r.Msg)
		return nil
	}
	key := collapseKey(r)
	if id := r.Attrs[attrQuestionID]; id != "" {
		// Each question is its own record: two popups never merge.
		key += "\x00question\x00" + id
	}
	if milestone {
		// Consecutive Setup steps are separate records even when their action
		// words and attribute names are identical.
		key += "\x00" + r.Attrs["setup_step"]
	}
	if g := a.groups[key]; g != nil {
		if now.Before(g.windowEnd) {
			if g.count == 0 {
				g.first = now
			}
			g.count++
			g.collapsedAll++
			g.last = now
			g.lastRecord = r
			g.windowEnd = now.Add(e.p.CollapseWindow)
			a.collapsed++
			a.ring[len(a.ring)-1].persisted = true
			return nil
		}
		out = append(out, e.closeGroupLocked(a, g)...)
	}
	if len(a.groups) >= 256 {
		var oldest *collapseGroup
		for _, g := range a.groups {
			if oldest == nil || g.created < oldest.created {
				oldest = g
			}
		}
		out = append(out, e.closeGroupLocked(a, oldest)...)
	}
	a.created++
	a.groups[key] = &collapseGroup{key: key, windowEnd: now.Add(e.p.CollapseWindow), flushAt: now.Add(e.p.CollapseFlush), created: a.created}
	if reason := e.limitLocked(a, r, now); reason != "" {
		a.memoryOnly++
		a.limited[reason]++
		countPattern(a.limitedPattern, r.Msg)
		if a.limitedSince.IsZero() {
			a.limitedSince = now
		}
		return out
	}
	a.ring[len(a.ring)-1].persisted = true
	if r.Level >= LevelError && e.appBudgetLeftLocked(a) {
		anchor := e.instance + ":" + strconv.FormatUint(e.seq, 10)
		out = append(out, e.contextLocked(a, now, until, anchor)...)
		// The ERROR carries the anchor its context records carry.
		r.Attrs = withAttrs(r.Attrs, map[string]string{AttrContextAnchor: anchor})
	}
	return append(out, e.rowLocked(a, r))
}

// linkLocked records that a trusted writer's record about an application
// links the writer and the program it names as having served the call to
// that application (ruling C4: the runtime's request records).
func (e *tierEngine) linkLocked(em Emitter, now time.Time) {
	if em.Subject == "" {
		return
	}
	e.writers[em.Program] = true
	links := e.served[em.Subject]
	if links == nil {
		links = map[string]time.Time{}
		e.served[em.Subject] = links
	}
	for _, program := range []string{em.Program, em.Served} {
		if program == "" || program == em.Subject {
			continue
		}
		links[program] = now
		if a := e.apps[em.Subject]; a != nil && a.after != nil && now.Before(a.after.until) {
			a.after.linked[program] = true
		}
	}
	// A link older than the context window serves no ERROR any more.
	if len(links) > 64 {
		for program, at := range links {
			if now.Sub(at) > e.p.ContextWindow {
				delete(links, program)
			}
		}
	}
}

// linkedLocked returns the other programs that served app in the window from
// from: every trusted writer of records about callers, and each program a
// record about app names as having served it then.
func (e *tierEngine) linkedLocked(app string, from time.Time) map[string]bool {
	linked := map[string]bool{}
	for program := range e.writers {
		linked[program] = true
	}
	for program, at := range e.served[app] {
		if !at.Before(from) {
			linked[program] = true
		}
	}
	delete(linked, app)
	return linked
}

// windowRowLocked persists a record below the kept level that falls in an
// open error window: the erroring application's own record as after_error,
// or a linked program's record as context_other, charged to the erroring
// application (ruling C4).
func (e *tierEngine) windowRowLocked(a *appTier, r Record, now time.Time) (tierRow, bool) {
	if len(e.windows) == 0 {
		return tierRow{}, false
	}
	e.pruneWindowsLocked(now)
	program := a.emitter.Program
	for _, w := range e.windows {
		if w.total >= contextRecordsMax || w.app.overQuota || !e.appBudgetLeftLocked(w.app) {
			continue
		}
		mark := contextOther
		switch {
		case w.app == a:
			if w.own >= contextAfterRecords {
				continue
			}
			w.own++
			mark = contextAfterError
		case w.linked[program] && w.others[program] < contextOtherRecords:
			w.others[program]++
		default:
			continue
		}
		w.total++
		a.ring[len(a.ring)-1].persisted = true
		rec := r
		rec.Attrs = withAttrs(rec.Attrs, map[string]string{AttrContext: mark, AttrContextAnchor: w.anchor})
		return e.chargedRowLocked(w.app, a.emitter, rec), true
	}
	return tierRow{}, false
}

// limitLocked names why a record that would be persisted stays in memory.
func (e *tierEngine) limitLocked(a *appTier, r Record, now time.Time) string {
	switch {
	case !e.appBudgetLeftLocked(a):
		return "daily_budget"
	case a.overQuota:
		return "quota"
	}
	// The rate is the app's: every box of it draws on one pair of buckets.
	shared := a
	if key := budgetKey(a.emitter.Program); key != a.emitter.Program {
		if shared = e.rates[key]; shared == nil {
			shared = &appTier{}
			e.rates[key] = shared
		}
	}
	bucket := &shared.normal
	if r.Level >= LevelError {
		bucket = &shared.errors
	}
	if !bucket.take(now, e.p.Rate, e.p.Burst) {
		return "rate"
	}
	return ""
}

func (e *tierEngine) appBudgetLeftLocked(a *appTier) bool {
	var spent int64
	key := budgetKey(a.emitter.Program)
	for program, other := range e.apps {
		if budgetKey(program) == key {
			spent += other.written + other.pending
		}
	}
	return spent < e.p.ApplicationDailyBudget && e.written+e.pendingLocked() < e.p.DailyBudget
}

// budgetKey is the application a program's budget, rate and quota count on:
// the program itself, and for one OA box its app's box subject, box:<app>.
// The boxes of one app share one budget, apart from the app outside a box
// (LOG-B1).
func budgetKey(program string) string {
	if app, ok := identity.BoxAppSubject(program); ok {
		return app
	}
	return program
}

func (e *tierEngine) pendingLocked() int64 {
	var n int64
	for _, a := range e.apps {
		n += a.pending
	}
	return n
}

func (e *tierEngine) rowLocked(a *appTier, r Record) tierRow {
	size := estimateRow(r, a.emitter)
	a.pending += size
	return tierRow{record: r, emitter: a.emitter, reserved: size}
}

// contextLocked persists an ERROR's context from before it, once each, and
// opens or extends the window after it (LOG-S16, ruling C4). Before: up to
// ContextRecords of the application's unpersisted records below its kept
// level from the ContextWindow before the ERROR, marked before_error, and up
// to 64 such records of each linked program, marked context_other. Every row
// carries the ERROR's anchor and counts on the erroring application's budget.
// The ContextWindow ends at until, the ERROR's arrival or the earlier time a
// crash happened; the window after the ERROR opens at now.
func (e *tierEngine) contextLocked(a *appTier, now, until time.Time, anchor string) []tierRow {
	windowFrom := until.Add(-e.p.ContextWindow)
	from := windowFrom
	if a.contextMark.After(from) {
		from = a.contextMark
	}
	a.contextMark = now
	out := e.pickLocked(a, a, from, until, e.p.ContextRecords, contextBeforeError, anchor, true)
	linked := e.linkedLocked(a.emitter.Program, windowFrom)
	programs := make([]string, 0, len(linked))
	for program := range linked {
		programs = append(programs, program)
	}
	sort.Strings(programs)
	others := map[string]int{}
	for _, program := range programs {
		other := e.apps[program]
		if other == nil || other == a {
			continue
		}
		n := min(contextOtherRecords, contextRecordsMax-len(out))
		if n <= 0 || !e.appBudgetLeftLocked(a) {
			break
		}
		picked := e.pickLocked(a, other, windowFrom, until, n, contextOther, anchor, false)
		others[program] = len(picked)
		out = append(out, picked...)
	}
	if w := a.after; w != nil && now.Before(w.until) {
		// A further ERROR in the window extends it once, to at most
		// contextAfterLongest after the first.
		if !w.extended {
			w.extended = true
			w.until = minTime(now.Add(contextAfterWindow), w.first.Add(contextAfterLongest))
		}
		for program := range linked {
			w.linked[program] = true
		}
	} else {
		w = &errorWindow{app: a, anchor: anchor, first: now, until: now.Add(contextAfterWindow), linked: linked, others: others, total: len(out)}
		a.after = w
		e.windows = append(e.windows, w)
	}
	sortRowsBySeq(out)
	return out
}

// pickLocked returns, oldest first, up to n of source's ring entries from
// from until until that are unpersisted and below source's kept level, marked
// as context of an ERROR of app and charged to app. skipNewest leaves out the
// newest entry, which is the ERROR itself.
func (e *tierEngine) pickLocked(app, source *appTier, from, until time.Time, n int, mark, anchor string, skipNewest bool) []tierRow {
	keep := e.keepLevel(source)
	last := len(source.ring) - 1
	if skipNewest {
		last--
	}
	var picked []int
	for i := last; i >= 0 && len(picked) < n; i-- {
		entry := source.ring[i]
		if entry.at.Before(from) {
			break
		}
		if entry.at.After(until) {
			continue
		}
		if !entry.persisted && entry.record.Level < keep {
			picked = append(picked, i)
		}
	}
	out := make([]tierRow, 0, len(picked))
	for j := len(picked) - 1; j >= 0; j-- {
		entry := &source.ring[picked[j]]
		entry.persisted = true
		rec := entry.record
		rec.Attrs = withAttrs(rec.Attrs, map[string]string{AttrContext: mark, AttrContextAnchor: anchor})
		row := e.chargedRowLocked(app, entry.emitter, rec)
		row.seq = entry.seq
		out = append(out, row)
	}
	return out
}

// chargedRowLocked is a row of em's record whose bytes count on app's budget.
func (e *tierEngine) chargedRowLocked(app *appTier, em Emitter, r Record) tierRow {
	size := estimateRow(r, em)
	app.pending += size
	row := tierRow{record: r, emitter: em, reserved: size}
	if em.Program != app.emitter.Program {
		row.charge = app.emitter.Program
	}
	return row
}

// sortRowsBySeq orders context rows as their records entered the rings.
func sortRowsBySeq(rows []tierRow) {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].seq < rows[j].seq })
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func (e *tierEngine) closeGroupLocked(a *appTier, g *collapseGroup) []tierRow {
	delete(a.groups, g.key)
	if g.count == 0 {
		return nil
	}
	return []tierRow{e.repeatRowLocked(a, g)}
}

func (e *tierEngine) repeatRowLocked(a *appTier, g *collapseGroup) tierRow {
	rec := g.lastRecord
	rec.Attrs = withAttrs(rec.Attrs, map[string]string{
		AttrRepeatCount: strconv.FormatInt(g.count, 10),
		AttrRepeatFirst: g.first.UTC().Format(time.RFC3339Nano),
		AttrRepeatLast:  g.last.UTC().Format(time.RFC3339Nano),
	})
	g.count = 0
	// Counts are written past the budget: they are what says the budget hit.
	size := estimateRow(rec, a.emitter)
	a.pending += size
	return tierRow{record: rec, emitter: a.emitter, reserved: size}
}

// tick closes expired repeat groups, writes open groups' counts on their
// flush cadence and writes due summary records.
func (e *tierEngine) tick() []tierRow {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.p.Now()
	e.rollLocked(now)
	var out []tierRow
	e.pruneContextLocked(now)
	programs := make([]string, 0, len(e.apps))
	for program := range e.apps {
		programs = append(programs, program)
	}
	sort.Strings(programs)
	for _, program := range programs {
		a := e.apps[program]
		keys := make([]string, 0, len(a.groups))
		for key := range a.groups {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			g := a.groups[key]
			switch {
			case !now.Before(g.windowEnd):
				out = append(out, e.closeGroupLocked(a, g)...)
			case g.count > 0 && !now.Before(g.flushAt):
				out = append(out, e.repeatRowLocked(a, g))
				g.flushAt = now.Add(e.p.CollapseFlush)
			}
		}
		out = append(out, e.noticesLocked(a, now)...)
	}
	return out
}

// pruneContextLocked drops expired error windows and links older than the
// context window.
func (e *tierEngine) pruneContextLocked(now time.Time) {
	e.pruneWindowsLocked(now)
	for subject, links := range e.served {
		for program, at := range links {
			if now.Sub(at) > e.p.ContextWindow {
				delete(links, program)
			}
		}
		if len(links) == 0 {
			delete(e.served, subject)
		}
	}
}

// pruneWindowsLocked drops expired error windows.
func (e *tierEngine) pruneWindowsLocked(now time.Time) {
	open := e.windows[:0]
	for _, w := range e.windows {
		if now.Before(w.until) {
			open = append(open, w)
		} else if w.app.after == w {
			w.app.after = nil
		}
	}
	clear(e.windows[len(open):])
	e.windows = open
}

func (e *tierEngine) noticesLocked(a *appTier, now time.Time) []tierRow {
	var out []tierRow
	var total int64
	for _, n := range a.limited {
		total += n
	}
	if total > 0 {
		every := e.p.LimitedNotice
		if a.limited["daily_budget"] > 0 {
			every = e.p.BudgetNotice
		}
		last := a.noticeAt
		if last.IsZero() {
			last = a.limitedSince
		}
		if !now.Before(last.Add(every)) {
			reasons := make([]string, 0, len(a.limited))
			for reason := range a.limited {
				reasons = append(reasons, reason)
			}
			sort.Strings(reasons)
			attrs := map[string]string{AttrLimitedDropped: strconv.FormatInt(total, 10), AttrLimitedReason: strings.Join(reasons, ",")}
			topPatterns(a.limitedPattern, attrs)
			out = append(out, e.noticeRowLocked(a, now, "records kept in memory only", attrs))
			a.limited, a.limitedPattern = map[string]int64{}, map[string]int64{}
			a.noticeAt, a.limitedSince = now, time.Time{}
		}
	}
	if a.levelNoticeAt.IsZero() {
		a.levelNoticeAt = now
	}
	if !now.Before(a.levelNoticeAt.Add(e.p.LevelNotice)) {
		if a.levelOnly >= e.p.LevelNoticeMin {
			attrs := map[string]string{AttrLimitedDropped: strconv.FormatInt(a.levelOnly, 10), AttrLimitedReason: "level"}
			topPatterns(a.levelPattern, attrs)
			out = append(out, e.noticeRowLocked(a, now, "records below the kept level stayed in memory", attrs))
		}
		a.levelOnly, a.levelPattern, a.levelNoticeAt = 0, map[string]int64{}, now
	}
	return out
}

func (e *tierEngine) noticeRowLocked(a *appTier, now time.Time, msg string, attrs map[string]string) tierRow {
	rec := Record{Schema: SchemaVersion, Time: Timestamp{Time: now.UTC()}, Level: LevelWarn, Msg: msg, Attrs: attrs}
	size := estimateRow(rec, a.emitter)
	a.pending += size
	return tierRow{record: rec, emitter: a.emitter, reserved: size}
}

// settle replaces a row's reservation with the on-disk bytes it caused.
func (e *tierEngine) settle(program string, reserved, written int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rollLocked(e.p.Now())
	a := e.apps[program]
	if a == nil {
		return
	}
	a.pending = max(a.pending-reserved, 0)
	a.written += written
	e.written += written
}

// restore charges bytes an earlier run wrote today.
func (e *tierEngine) restore(program string, em Emitter, written int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.app(em)
	a.written += written
	e.written += written
}

// setOverQuota marks every program counting on program's budget key.
func (e *tierEngine) setOverQuota(program string, over bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := budgetKey(program)
	for p, a := range e.apps {
		if budgetKey(p) == key {
			a.overQuota = over
		}
	}
}

func (e *tierEngine) pushRingLocked(a *appTier, r Record, now time.Time) {
	size := ringSize(r)
	e.seq++
	a.ring = append(a.ring, ringEntry{record: r, emitter: a.emitter, at: now, size: size, seq: e.seq})
	a.ringBytes += size
	e.ringTotal += size
	for a.ringBytes > e.p.RingPerApplication && len(a.ring) > 1 {
		e.dropOldestLocked(a)
	}
	for e.ringTotal > e.p.RingTotal {
		// The chattiest application gives up its oldest record first.
		var largest *appTier
		for _, other := range e.apps {
			if len(other.ring) > 0 && (largest == nil || other.ringBytes > largest.ringBytes) {
				largest = other
			}
		}
		if largest == nil {
			break
		}
		e.dropOldestLocked(largest)
	}
}

func (e *tierEngine) dropOldestLocked(a *appTier) {
	a.lostThrough = a.ring[0].seq
	a.ringBytes -= a.ring[0].size
	e.ringTotal -= a.ring[0].size
	a.ring[0] = ringEntry{}
	a.ring = a.ring[1:]
	if cap(a.ring) > 4*len(a.ring)+64 {
		a.ring = append([]ringEntry(nil), a.ring...)
	}
}

func ringSize(r Record) int64 {
	n := int64(96 + len(r.Msg) + len(r.Job))
	for k, v := range r.Attrs {
		n += int64(len(k) + len(v) + 16)
	}
	for _, hop := range r.Identity {
		n += int64(len(hop.Exe) + len(hop.By) + len(hop.User) + 64)
	}
	return n
}

// estimateRow is an upper estimate of a row's encoded bytes, reserved against
// the budget until the store reports the compressed bytes it wrote.
func estimateRow(r Record, em Emitter) int64 {
	return ringSize(r) + int64(len(em.Account)+len(em.Program)+len(em.Key)) + 128
}

// collapseKey is a record's level, its message with digit runs masked and its
// attribute keys.
// attrQuestionID names the question a record is about; records about
// different questions never collapse into one.
const attrQuestionID = "question.id"

func collapseKey(r Record) string {
	keys := make([]string, 0, len(r.Attrs))
	for k := range r.Attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return strconv.Itoa(int(r.Level)) + "\x00" + maskDigits(r.Msg) + "\x00" + strings.Join(keys, "\x01")
}

func maskDigits(s string) string {
	var b strings.Builder
	digits := false
	for _, c := range s {
		if c >= '0' && c <= '9' {
			if !digits {
				b.WriteByte('#')
			}
			digits = true
			continue
		}
		digits = false
		b.WriteRune(c)
	}
	return b.String()
}

func countPattern(patterns map[string]int64, msg string) {
	pattern := maskDigits(msg)
	if len(pattern) > 120 {
		pattern = cut(pattern, 120)
	}
	if _, ok := patterns[pattern]; ok || len(patterns) < 64 {
		patterns[pattern]++
	}
}

func topPatterns(patterns map[string]int64, attrs map[string]string) {
	type entry struct {
		pattern string
		n       int64
	}
	all := make([]entry, 0, len(patterns))
	for p, n := range patterns {
		all = append(all, entry{p, n})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].n != all[j].n {
			return all[i].n > all[j].n
		}
		return all[i].pattern < all[j].pattern
	})
	for i := 0; i < len(all) && i < 3; i++ {
		attrs[AttrLimitedTop+strconv.Itoa(i+1)] = strconv.FormatInt(all[i].n, 10) + " " + all[i].pattern
	}
}

func withAttrs(attrs map[string]string, add map[string]string) map[string]string {
	out := make(map[string]string, len(attrs)+len(add))
	for k, v := range attrs {
		out[k] = v
	}
	for k, v := range add {
		out[k] = v
	}
	return out
}

// TierStats reports what a tiered store did since it opened.
type TierStats struct {
	// Written is every byte the store wrote to disk: appended members,
	// segment indexes and compaction rewrites.
	Written      int64
	Applications map[string]ApplicationTierStats
}

// ApplicationTierStats is one application's share.
type ApplicationTierStats struct {
	// WrittenToday is the on-disk bytes charged to the application today.
	WrittenToday int64
	// Admitted counts every record the application wrote. MemoryOnly counts
	// records kept only in the ring; Collapsed counts repeats folded into a
	// collapsed record.
	Admitted, MemoryOnly, Collapsed int64
	RingBytes                       int64
	RingRecords                     int
}

func (e *tierEngine) stats() map[string]ApplicationTierStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]ApplicationTierStats, len(e.apps))
	for program, a := range e.apps {
		out[program] = ApplicationTierStats{WrittenToday: a.written, Admitted: a.admitted, MemoryOnly: a.memoryOnly, Collapsed: a.collapsed, RingBytes: a.ringBytes, RingRecords: len(a.ring)}
	}
	return out
}

// ringOf copies one program's memory ring, oldest first. A reader outside
// the package reads the ring as MemoryRecords through ReadMemory.
func (e *tierEngine) ringOf(program string) []ringEntry {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.apps[program]
	if a == nil {
		return nil
	}
	return slices.Clone(a.ring)
}

func (e *tierEngine) setKeep(program string, level *Level) {
	e.mu.Lock()
	defer e.mu.Unlock()
	a := e.apps[program]
	if a == nil {
		a = e.app(Emitter{Program: program})
	}
	a.keep = level
}
