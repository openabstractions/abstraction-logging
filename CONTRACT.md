# abstraction.logging contract

Remote profile: the current service methods retain `local` (explicit or
default); the general paired listener does not offer this capability. Retained
capability-specific delegation keeps its existing contract and is separate
from that listener. Held by: `idl/gen/service_test.go`
(`TestDispatcherTableCarriesRemoteProfile`) and `serve/runtime_remote_test.go`
(`TestRemoteRuntimeDescribeUsesLiveGrantAndExplicitServices`).

Binds: `logging.thrift`

`logging.thrift` defines `abstraction.logging/sink@1`, the record-submission
service every writer targets, and the retained-history services
`abstraction.logging/reader@1` and `abstraction.logging/observer@1`, which
read what a provider kept. This page states what a record looks like, where
one goes, what a reader may believe about who wrote it, and what the history
services promise about the pages they return. It does not state a logging
API, because the language already has one. [README.md](README.md) is the
door — what this module is, how to obtain it, one example that runs.

## Reading this page

The conventions every OA contract carries are stated once in [CONVENTIONS.md](https://github.com/openabstractions/abstractions/blob/main/idl/CONVENTIONS.md); a rule here that applies one cites its `CONV-` id.

Key words follow idl/CONVENTIONS.md.

A rule id such as `LOG-R1` is declared once, in bold brackets before its
title, at the head of the rule it names; a citation that resolves to no rule
here is a defect in one of the two. Tests and refusals cite it the same way,
`[LOG-R1]`. A retired id is never reused; [HISTORY.md](HISTORY.md) keeps it
with the release it left. `HISTORY.md` also carries this contract's prior
art and what was measured or tested, linked from here and linking back. The
scenarios are in `testdata/scenarios/`.

| letter | meaning |
| --- | --- |
| R | record — the shape of one encoded line |
| S | sink — where a record goes and how delivery degrades |
| I | identity — the attestation chain and who may be believed |
| P | pages — what a sink attests it separates, and the retained-history reader's bounded pages |
| N | native — the operating system's own log sources and their protected pages |

`A` (admission) and `E` (error and outcome) are reserved with one meaning in
every contract (S12) and are not separately declared here: every rule below
states its own admission and outcome inline. `X` (extension) is unused.

This release renames no wire field or method of `sink@1`, `reader@1` or
`observer@1`; Reading this page carries no prose-to-wire table.

## Rules

### [Record](https://openabstractions.github.io/reference.html#concept-log.record)

**[LOG-R1] One record, one line.** A record MUST be a single JSON object,
terminated by exactly one LF, put on the wire in one write. That is what
lets several processes on several machines append to one file and
interleave whole lines rather than halves of two, and it is why an
oversized record is shrunk rather than split.

**[LOG-R2] Unknown schema refused whole.** Every record MUST carry a schema
number. A reader that meets a number it does not understand MUST refuse the
whole record rather than reading the fields it recognises. These lines are
the interface between programs not built together. A newer writer's record
must not be silently misread by an earlier reader.

**[LOG-R3] A level is a number, not a name.** The scale is the one `slog`
uses — debug -4, info 0, warn 4, error 8 — because names do not survive
translation: Python has no trace and no fatal, Go has no critical, and a
name-based format forces every implementation to invent a mapping and get
it subtly wrong.

**[LOG-R4] Named by distance, never rounded.** A number that falls between
two landmarks MUST be named by the landmark below it and its distance from
it, `ERROR+4`. The service MUST NOT round it to the nearer landmark. An
implementation whose language has a level this scale does not name places
it between landmarks and nobody has to agree on what to call it.

**[LOG-R5] An attribute value is a string.** An attribute value MUST be a
string. A JSON number is how an int64 quietly becomes a float64 across a
language boundary, and a log line that silently rounds a byte count is
worse than one that quotes it. An integer arrives as its decimal digits.

**[LOG-R6] A group flattens to a dotted key.** A nested value MUST be
flattened to a dotted key. A nested object is the obvious alternative and
the wrong one: the value of a shared sink is that a search for one key
works, and dotted keys keep every value on the line that mentions it.

**[LOG-R7] A timestamp is fixed width.** A timestamp MUST carry six
fractional digits always, with the zone designator `Z`. Trailing zeros MUST
NOT be trimmed. One module shipped a cross-language defect here because one
implementation trimmed them and another did not, and both cited the same
instant.

**[LOG-R8] UTF-8, cut on a character boundary.** A line MUST be UTF-8, and
text shortened to fit a cap MUST be cut on a character boundary. Slicing at
a byte index splits a character, and a JSON string carrying half of one is
not JSON. The damage is quiet in a different way in each implementation:
one encoder substitutes a replacement character and writes a corrupted
message that still parses, another writes bytes no reader can decode, and a
reader comparing the two sees a format disagreement rather than a shortened
message.

**[LOG-R9] [Record](https://openabstractions.github.io/reference.html#concept-log.record) content is data.** The service, every provider, every
bridge handler and every reader MUST treat the message, the job and every
attribute as inert text. No lookup, substitution, template expansion with
external resolution, deserialization into objects or evaluation happens on
any of them. A record carrying `${jndi:ldap://x/a}`, `%n`, `{0}` or `$(id)`
reads back byte-identical. Log4Shell and its follow-up CVEs came from
message lookups inside a logging library.

Anything a particular logger knows that this record does not name travels
in the attributes. No field is added for it, which is what lets one module
learn something new without every other implementation changing shape.

### [Sink](https://openabstractions.github.io/reference.html#concept-log.sink)

The **service sink**, resolved through the facade, answers this question.
It is the logging capability an application adopts: Go [Default](https://openabstractions.github.io/reference.html#concept-logging.default-handler), `NewDefaultHandler`, `Resolve` and `Handler.Check`, and
each language's `resolve_logging_sink`. `LOG-S11` governs its absent service, and
`LOG-S12` and `LOG-S13` a service that disappears after binding. The
logging service keeps records in its store (Go `go/service/store`), where
the line-cap rules `LOG-S6`, `LOG-S9` and `LOG-S10` apply.

**[LOG-S1] Removed in 0.9.0.** The environment chain it described was
removed with the local sink.

**[LOG-S2] Removed in 0.9.0.** The environment chain it described was
removed with the local sink.

**[LOG-S3] Removed in 0.9.0.** The discarding sink at the end of the
environment chain was removed with the local sink.

**[LOG-S4] Removed in 0.9.0.** The environment chain it described was
removed with the local sink.

**[LOG-S5] Removed in 0.9.0.** The socket fallback of the environment chain was
removed with the local sink. A retry lives in the service sink's
asynchronous delivery loop (`LOG-S12`), which runs after the log statement
that queued the record has returned.

**[LOG-S6] Shrunk, never dropped or split.** A record over a sink's line
cap MUST be shrunk until it fits and MUST be marked as shrunk. It MUST NOT
be dropped and MUST NOT be split across two writes: dropping loses the
event most likely to matter, the one carrying a giant payload, and
splitting breaks the one property that lets several writers share a file.

The additive Go owned-audit path `EncodeAttributedExact`,
`WriteAttributedExact` and `WithExactEmitter` accepts a trusted explicit
physical-row cap and preserves every supplied value. It is restricted to the
existing OS-locked, single-writer retained provider. A row exceeding that cap
returns `ErrLineCap` without writing; it never enters this shrink ladder.
The complete-row encoder, including private emitter evidence and newline, is
the shared size-check and append authority. A successful size check reserves
no storage, and an I/O failure may leave a partial append. This path supplies
no large-write atomicity promise for shared files or multiple writers.
Ordinary `Write`, `WriteAttributed`, `WithEmitter` and `MaxLine` retain their
existing behavior and published Go signatures.

**[LOG-S9] Shrinking is a finite ladder.** Every step MUST narrow the
record. The message is not the only thing on a record that can be too
long: identity and job travel with it, and where the retained metadata
alone exceeds the cap there is no shorter message to find — a
one-character message does not halve, and an empty one cannot shrink at
all. A step either shortens the message or drops one named piece of
metadata. A step that would not make the encoded record strictly smaller is
not taken, and what was dropped is named on the line beside the shrink
mark. A shrink that can produce a size it has already produced is a sink
that never returns, which is worse than any line it could have written.

**[LOG-S10] Below the floor, refused whole.** A cap no record can fit under
MUST be refused, and nothing MUST be written. Below the smallest line this
module can encode — a schema number, an instant, a level and the shrink
mark — there is no record that both fits and is a record, and writing the
oversized line anyway would break `LOG-R1` for every other writer sharing
the file. The refusal is distinguishable from a failure to write, because a
cap too small is something the application configured and a failure to
write is something the disk did. This is the only size a sink refuses;
every other oversized record shrinks.

**[LOG-S7] Removed in 0.9.0.** The fan-out sink was removed with the local
sink.

**[LOG-S8] Removed in 0.9.0.** The environment-chain default handler was
removed with the local sink. The service-resolved default, Go `Default`,
reports an absent runtime as the resolution error of `LOG-S11`. Its
fallback is the native logger that the adopter installs explicitly beside
the facade (`LOG-S15`).

**[LOG-S11] Absent service is the resolution error.** A service sink MUST
report an absent service as the facade's resolution error, and the record
MUST go to no other sink than the native logger of `LOG-S15`. An application
that adopted logging requires the
service, as a program using a graphics API requires its driver (owner
ruling, 2026-09-16). When no runtime is installed or reachable, or the
runtime offers no logging sink, the eager resolution fails with the
resolution error: `runtime_unavailable` or the resolver's refusal, with the
capability, the contract and what was looked for. Starting a sink or a
one-line adoption (`LOG-S17`) never waits and never fails for an absent
runtime. Each language's check call (Go `Handler.Check`, Python `check`,
JavaScript `check`, Rust `Started::check`, C++ `StartedLogging::check`)
waits for the binding within the caller's deadline, or as long as the
runtime answers when the caller gives none, and reports the resolution
error. A write queues its record
at once in the bounded queue of `LOG-S12`, and the log statement never waits
on resolution or on a runtime start. The queue binds in the background,
retries with `LOG-S12`'s backoff and reports the error through `LOG-S13`.
A stopped installed runtime is started in the background, one start at a
time; after a failed start the next waits 5 s, doubling up to 1 min.
Closing a sink that never bound tries to bind once more within the caller's
deadline, or, when the caller gives none, until the runtime answers: a runtime
proving a program it has not seen before may take seconds on a busy machine,
and the resolution itself sets no time of its own. When that binding fails,
every queued record is counted failed and close reports how many records
were not delivered and the resolution error: Go returns it, and Python,
JavaScript, Rust and C++ count the records failed and write one
standard-error line. Writing the
record to the standard error stream, a file or a discarding sink in its
place would hide the missing runtime from the operator who enabled
logging, and the ruling names that substitution a defect. A fallback is the
native logger an adopter installs beside the facade (`LOG-S15`).

**[LOG-S12] Bounded queue, backoff, rebind.** A bound service sink whose
service disappears MUST keep its records in a bounded queue, MUST retry
them with backoff, and MUST rebind through the facade; the application
keeps running and the records go to no other sink. The runtime is a
supervised process, and a service that disappears after binding is that
process restarting at the same endpoint within seconds (decision
2026-09-16, `research/logging-sink-loss/DECISION.md`). Each language's
asynchronous handler holds the policy:

- The queue holds 1024 records by default, counting the record being
  delivered. A record leaves the queue when it is delivered.
- When the queue is full, the newest record is dropped and counted, and the
  log statement returns at once. No log statement waits on the service.
- A failed delivery keeps its record at the head of the queue. The handler
  rebinds at once: it selects the installed runtime again, checks its trust
  again and resolves `abstraction.logging/sink@1` again. It then retries
  after waiting 100 ms, doubling after each failed retry up to 5 s, each
  wait varied by up to 20% either way, and rebinds again before each retry.
  A handler over a client its application resolved rebinds through the
  resolve function the application supplied, and one given none retries the
  same client. A record the writer cannot encode, or that the transport
  refuses before sending it, is counted failed and leaves the queue, and
  delivery continues with the next record.
- Each delivery is bounded by a write timeout, 5 s by default. A delivery
  that times out is a failed delivery.
- Closing drains the queue until the caller's deadline, or for 5 s when
  the caller gives none. The record being
  delivered at the deadline is counted failed, and the records behind it
  are counted abandoned.
- Records go to no disk spool and no other sink. Durability belongs to the
  service's history, and a local runtime that relays to a remote service
  buffers in that history.

An application that must not run without its audit trail reads the
handler's `failing` state and stops itself.

**[LOG-S13] Four typed ways to see the loss.** A handler that loses its
service MUST make the loss visible in four typed ways.

- **Counts.** Every handler exposes `accepted`, `dropped`, `written`,
  `failed`, `abandoned`, `queued`, `failing` and `last_error` in its
  language's idiom. Every record handed to the handler is exactly one of
  accepted or dropped. Every accepted record ends as exactly one of
  written, failed or abandoned, or is still queued.
- **Transitions.** `on_failure(error, counts)` runs when a delivery fails
  after the previous one succeeded, once the first rebind attempt has
  returned. `on_recovery(counts)` runs when a retry reaches the service
  again, and `on_overflow(counts)` on the first dropped record since the
  queue was last empty. Each runs once per run of its condition, on the
  thread that observed it, before the handler continues. The error is the
  typed resolution error when that rebinding failed, and the delivery's
  error otherwise.
- **Default reporter.** A handler given none of the three callbacks writes
  one line per transition on its language's error stream:
  `abstraction.logging: service unreachable (<class>); <queued> queued, <dropped> dropped`,
  `abstraction.logging: queue full, dropping newest records; <queued> queued, <dropped> dropped`
  and `abstraction.logging: delivering again; <dropped> dropped`. The class
  is the resolution status when rebinding failed, `timeout` when the
  delivery timed out, and `write_failed` otherwise. The line reports the
  sink's state and MUST NOT carry a record.
- **Gap record.** A retry after a failure first delivers one record at
  level WARN, message `records dropped while the sink was unreachable`,
  with the attributes `dropped`, `since` and `until` (fixed-width instants,
  `LOG-R7`) and the handler's hop 0 claim. Its delivery is the recovery. It
  is not counted as accepted or written, and the queued records follow it
  in order.

  Every drop of an outage is reported by one gap record. An outage's drops
  are the records dropped from the last delivery before its failure until
  the queue is first empty after its recovery. `dropped` counts the
  outage's drops that no delivered gap record reported, up to the moment
  the gap record is built. Records dropped later, while that record is
  delivered or while the queue drains, go to a later gap record. The first
  time the queue is empty after the recovery, a handler holding unreported
  drops delivers another gap record with their count before it takes the
  next record. A failure before then carries them into that failure's gap
  record. `since` is when the failure began for an outage's first gap
  record, and the previous gap record's `until` for a later one; `until`
  is when the record was built. Once the queue has drained, the `dropped`
  attributes of an outage's delivered gap records sum to its drops. A
  close that reaches its deadline first leaves the rest unreported, as it
  leaves records abandoned.

**[LOG-S14] History retention.** The history MUST be retained under
`logs_max_use` and `logs_max_retention` (`research/storage-classes/DECISION.md`
§5, §8). The Go service-owned provider rotates `records.jsonl` monthly and
by size, removes expired completed segments by their newest write time,
and removes the oldest completed segments to meet the encoded-byte limit
(`go/service/store/retention.go`). The active writer remains protected under the same
mutex. The limit counts the active JSONL file and completed JSONL segments;
filesystem metadata and allocation rounding are outside it. `logs_max_use`
defaults to 10% of the file system capped at 4G and `logs_max_retention`
is unset by default, journald's own defaults for `SystemMaxUse` and
`MaxRetentionSec`. The reader's existing `gap` outcome is the only new
observable: a continuation whose unread records were removed returns `gap`,
the same outcome a reopened or truncated file already returns, and the caller
restarts from the empty cursor. Open, write and read enforce retention; hosts
collect daily and may call the native `Collect` under storage pressure. A
record larger than `logs_max_use` is refused by the provider and reported by
the host's existing error callback. Collection failures are reported and
prevent writes exceeding the bound. The runtime and standalone logging host
select the accepted default; native providers may supply byte/age policy.
Adopter-owned log files keep their existing lifecycle. No durability receipt or record schema change is
introduced. The person's controls over the retention keys are under
[Next](#next).

The tiered store counts saved gzip bytes, including unreadable completed
segments. A damaged file remains until it is due by age or size. Age
collection tries every due file. Size collection removes the oldest
completed file first and stops there if removal fails. A zero limit tries
every completed file and saves no new rows. Changes to resolved limits
apply immediately. Earlier cursor positions remain gaps during the same
open instance. Surviving segments keep their positions across a restart.
A damaged final segment with unknown length reserves the decoder's
segment limit before the next position is used.

On Windows, removal opens the recorded segment name relative to the held
archive folder and refuses links and folders. The same handle supplies
file identity, size and write time and marks the matching file for deletion.
Sharing and permissions can refuse the operation. OA counts the file
until its name is gone and changes no attributes or permissions to remove it.
Linux and macOS keep the existing healthy retention path during the
Windows preview. Damaged segments there count and stay until the ruled
private-folder check and rooted file-only unlink land. That rule admits
the possibility of a name swap by another process of the same account
between the metadata check and unlink.

Removal failures keep the bytes counted and are reported. A write that
fits still proceeds. The runtime keeps files within both limits when
disk space runs out. Both limits still apply to completed files while
appending is stopped. After a failed member write the store checks the
physical end on the held file. When a cut is needed, it checks the
restored end and syncs before appending or sealing again. Earlier saved
history remains readable if the writer or its index cannot be saved.
Readable segments keep a rebuilt index in memory when saving it fails.

After a cut, or when an unindexed segment's native write time differs from
the newest recorded `_oa_at` by more than two seconds early or one minute
late, the store holds the rebuilt index in memory. It checks the rows
again on the next start. Age uses the newest `_oa_at` while it is at or
before the current time. Without such a time it uses the native write time.
File checks always use the native write time, and a zero limit still applies.

The store takes its writer lock before listing or changing history files.
When it cannot take the lock, logging is unavailable and clients receive no
empty history. The store leaves existing files and permissions intact. Once
locked, a refused change leaves the healthy complete segments readable.
Held by: `go/service/store/tiered_recovery_time_test.go`,
`go/service/store/retention_test.go`, `serve/runtime_instance_test.go` and
`monitor/logs_page_test.go`.

**[LOG-S15] Native logger when no service is offered.** A service sink
given the native logger an adopter installs beside the facade MUST send its
records to that logger while the machine answers that it offers no logging
service before its first binding, and only then (owner ruling,
2026-09-15). The answer is one of:
no trusted runtime installation, a platform no runtime supports, or the
resolver's `unavailable`. Every other outcome stays the resolution error of
`LOG-S11`: `forbidden`, `incompatible`, `not_ready`, a trust failure, a
resolver deadline or transport error, a failed runtime start, and a write
failure after a successful binding.

- The native logger is the only switch, and the facade ships none.
- The native logger receives each record through the language's own
  logging: time, level, message and attributes. The identity chain stays
  behind, because no receiving service stamps it.
- On each transition into the fallback the native logger receives one WARN
  line, `abstraction.logging/sink@1 not offered: <class>`, with the class of
  `LOG-S13`. The transition back writes one line,
  `abstraction.logging/sink@1 offered again; records go to the service`.
- The machine is asked again at most once per 30 s, and a runtime installed
  later takes over without a restart. Records the native logger took are
  not replayed to the service.
- The handler's counts gain `native`: every accepted record ends as exactly
  one of written, native, failed or abandoned, or is still queued.

Go `DefaultWithNative(program, native slog.Handler)` and Python
`resolved_handler(native=logging.Handler)` implement it. Python reads no
installation as `abstraction.ipc` finding no native client and no recorded
installation, or, on Windows, default discovery's `runtime_unavailable` with
no installation recorded in the registry.

**[LOG-S16] Memory first, disk by policy.** The runtime's store is tiered
(designs/0.9.0/logging.md §3.2; architect rulings 2026-11-22, Logging, A4 to
A6). It applies to records applications write through the sink; the
runtime's own trusted records are written as before.

The host distinguishes rows that were not saved from rows that may be
saved. An attempted row counts as not saved only after the store confirms
its bytes are absent. Rows that may be saved have no position in this
run's saved history. After a restart a whole member joins saved history
in ordinary file order. The store releases pending reservations and
never retries those rows. A caller that retries can create a duplicate.
A direct runtime write reports which outcome applies. After a failed
sync the host reports that earlier saved rows may be lost on computer
stop. A later successful sync does not establish their durability.
Application rows stay in the normal memory ring for its usual lifetime.
The ring's persisted mark records the choice to save made at admission.
Damaged files count toward the whole-store limit and contribute no
bytes to any application's quota.

For a held-back index, the daily budget uses the newest `_oa_at` while it
is at or before the current time. Otherwise the index uses the native write
day. The store restores daily budget use from those indexes at each start.

- Every application record enters that application's memory ring: 1 MiB
  per application and 64 MiB in total, the largest ring giving up its oldest
  record first.
- Records at or above the application's kept level are persisted. The kept
  level is WARN, and the runtime's `--log-keep` selects another. Lower
  levels stay in the ring, which `ReadMemory` serves (LOG-P11). The person's
  per-application setting changes the level, and an application cannot
  change its own.
- A record the runtime writes directly under an application's emitter also
  enters that application's ring, as persisted.
- An ERROR also persists the application's context (architect ruling C4 of
  2026-11-23). Context records are unpersisted records below their
  program's kept level, each persisted once:
  - **Before:** up to 256 of the application's records from the 30 s before
    the ERROR, marked `logging.context = before_error`.
  - **After:** the application's records for the 10 s after it, at most
    128, marked `after_error`. A further ERROR in that window extends it
    once, to at most 30 s after the first.
  - **Others:** in the same before and after window, up to 64 records each
    from the programs that served the application: the runtime, which
    writes records about the application's requests, and each local
    provider such a record names as having served the call. They are marked
    `context_other`.
  - At most 512 context records persist per ERROR. Each carries
    `logging.context.anchor`, the ERROR's position in the runtime's memory
    sequence: the memory instance and the sequence number. The ERROR
    carries the same anchor.
  - Context bytes count against the erroring application's daily budget and
    quota, also after a restart, and the application's quota removes them
    first among its rows. A persisted record stays attributed to its emitter
    and is read under that emitter's rights. A shared interpreter is never
    named as a serving program.
- Records from one application with the same level, the same message with
  digit runs masked and the same attribute keys collapse within 10 s. The
  first is kept whole. One record with the last instance's message and
  attributes then carries `logging.repeat.count`, `logging.repeat.first` and
  `logging.repeat.last`. An open group writes its count at least once a
  minute and at shutdown.
- A token bucket per application admits 50 records per second with a burst
  of 1,000, and ERROR and above have a second bucket of the same size.
- Each application keeps at most 256 MiB of persisted history on disk, or a
  tenth of `logs_max_use` when that is smaller. Past it, the store removes
  that application's own oldest rows a segment at a time. A removed row
  becomes blank space in its segment: every other row keeps its position,
  and readers skip blank space.
- Each application may cause at most 512 MiB of on-disk bytes per UTC day,
  and applications together 2 GiB.
- A record the rate limit, quota or budget keeps in memory is counted. A
  summary record with `logging.limited.dropped`, `logging.limited.reason`
  (`rate`, `quota`, `daily_budget` or `level`) and the top three masked
  patterns in `logging.limited.top.1` to `.3` is written once a minute, once
  an hour for an exhausted budget, and once an hour for at least 1,000
  records below the kept level.
- History is gzip segments in `<out>.history`. Each batch of at most 256 KiB
  or 1 s is appended to the newest segment as one gzip member. A segment is
  sealed at 4 MiB uncompressed with an index beside it. Cursors address the
  uncompressed stream. On open the store cuts a torn final member off,
  rebuilds a missing index, and seals a plain active file an earlier runtime
  wrote into history.
- The store syncs within a second of a batch holding an ERROR, at once for
  ERROR+4 and above, within 30 s otherwise, and at shutdown.
- None of this produces a notice to the person. A logging failure is reported
  to the host and never fails the writer.

**[LOG-S17] One statement adopts logging.** Each language's adoption is one
statement after the import (designs/0.9.0/logging.md L2). The generator
emits it from `logging.thrift`: the sink marked `adopt = "true"` and the
`crash_hook` method. The statement returns at once. It attaches the
language's existing asynchronous handler (`LOG-S12`) to the language's own
logger where it has one and installs the generated crash hook (`LOG-S18`).
The handler resolves `abstraction.logging/sink@1` in the background, and
`abstraction.logging/crash@1` resolves after the sink binds or when a crash
is reported. The handle `start` returns is `Started`; C++ spells it
`StartedLogging` beside `start_logging`. Its `debug`, `info`, `warn` and
`error` write at `logging.thrift`'s `level_debug` to `level_error`.

| language | statement | logger |
|---|---|---|
| Go | `defer logging.Start("my-app").Stop()` | `log/slog` default |
| Python | `start("my-app")` from `abstraction.logging.adopt` | root `logging` logger |
| JavaScript | `await start('my-app')` from `@openabstractions/facade/logging` | the returned `Started`, and `console` until `close` |
| Rust | `abstraction_facade_logging::start("my-app")?` | the returned `Started`, and `logger()`; with `log-over-abstraction-logging`, `log`'s macros |
| C++ | `abstraction::facade::start_logging("my-app")` | the returned `StartedLogging` |

- With no runtime, the statement in every language starts and binds lazily
  as Go's `Default` does (`LOG-S11`): the handler's standard-error line
  names the resolution error, the check call returns it, and closing
  reports the records that were not delivered. Code that caught the
  resolution error around the statement keeps running; that catch never
  triggers.
- A runtime that offers the sink and refuses `crash@1` keeps logging. The
  adoption writes one WARN record saying crash reports are unavailable once
  it learns of the refusal, and crashes are not reported.
- Each language also takes an explicit machine or resolver, for tests and
  applications that name their runtime.

**[LOG-S18] Crashes are records the service builds.** A crash reaches the
logging service as raw text, and the service builds one record from it at
`logging.thrift`'s `crash_level`, ERROR+4, with message `crash` (designs/0.9.0/logging.md 3.6, L5; ruling A8 of
2026-11-22). The service stamps the time and the proven caller, cuts each
text on a character boundary keeping its head, and the store persists the
program's records from before it (`LOG-S16`). A report whose `time` lies
within the 24 hours before its arrival, and not after it, is recorded at
that time, and the records the store persists before it are those before
that time. Any other `time` is ignored, and the record carries the arrival
time. The record's attributes:

| key | value |
|---|---|
| `crash.kind` | `panic`, `exception`, `fatal` or `exit` |
| `crash.source` | `hook`, `supervisor`, `dispatcher` or `launcher` |
| `crash.value` | the panic value, or the exception's type and message; at most 16 KiB |
| `crash.stack` | the language's own stack text; at most 64 KiB |
| `crash.thread`, `crash.service`, `crash.method` | when known |
| `crash.exit_code`, `crash.pid` | for a crash a supervisor observed |
| `crash.<key>.truncated` | `true` on a text that was cut |

A crash arrives one of four ways:

- **Hook.** The generated hook of an adopting program captures the crash
  its language raised, cuts each text to the bound `logging.thrift` declares,
  drains its queued records for at most `crash_flush_timeout_ms`, calls
  `crash@1` `Report` and waits for the reply for at most
  `crash_report_timeout_ms`, then lets the process end as its language
  would. `Report` is local only (`remote = "local"`): the service records
  the proven caller, which across a gateway or a pairing would be the
  wrong program. Go: `Stop`
  recovers a panic of `main`'s goroutine. Python: `sys.excepthook` and
  `threading.excepthook`. JavaScript: `uncaughtException`, which receives
  unhandled rejections in Node's default mode. Rust: the panic hook. C++:
  `std::set_terminate`, with `std::stacktrace` where the standard library
  has it and an empty stack otherwise.
- **Dispatcher.** A generated Go dispatcher that recovers a handler panic
  writes it to standard error and, when the program installed its own
  `log/slog` handler, to that handler on its own goroutine as one ERROR
  record with `crash.source = dispatcher`. The process lives on, so the
  record is ERROR. The runtime installs such a handler, which writes the
  record to the runtime's own log.
- **OA's supervisor.** OA's own Go programs send Go's fatal output to a
  private file the supervisor creates for each launch and passes as an
  inherited handle, never by path. After the exit the supervisor reads it
  through its own handle: the runtime's crash reaches the runtime's next run
  on another inherited handle, and that run writes it to its own log; the
  runtime writes a provider's crash under the provider's program from its
  launch record.
- **Launcher.** A provider that launches an engine writes the engine's exit
  with its code. A notable exit's record also carries the engine's last
  output lines, at most 200 lines and 16 KiB, as `crash.output.private`.
  Engine output can quote one app's prompt (KIT-P2), and `LOG-P12` keeps the
  value to the provider and the person.

No crash record carries an environment variable, a command line, local
variables or memory. A crash can still carry a secret its exception message
quotes; redaction (`LOG-S19`) covers that.

**[LOG-S19] Redaction in the service.** The runtime's store redacts every
record before it enters a memory ring or reaches the disk: application
records, the runtime's own records and crash records (designs/0.9.0/logging.md
3.7, L6; architect ruling C1 of 2026-11-23). Clients redact nothing, and
generated code never renders an IDL field marked `secret = "true"` into a
record.

- The service first cuts an application record's message and each
  attribute value to 16 KiB (`max_message_bytes`) on a character boundary, keeping the head, and
  marks the record `logging.truncated = true`.
- An attribute whose key's last dotted segment holds `password`, `passwd`,
  `passphrase` or `secret`, or is or ends in `_` and one of `token`,
  `authorization`, `auth`, `cookie`, `set_cookie`, `api_key`, `apikey`,
  `access_key`, `secret_key`, `private_key`, `signing_key` or `credentials`,
  has its value replaced by `[redacted]`. Case does not matter, `-` reads as
  `_`, and a `.private` suffix is judged by the key it marks.
- In the message, every other value, the job and each hop's text claims,
  the credential shapes of go-core `redact.Values` are replaced, line by
  line: header and field values under a secret name, bearer credentials,
  URL user information, provider key prefixes, JSON Web Tokens and AWS
  access key ids. Google API keys are replaced as well.
- `logging.redacted` lists the replaced attribute keys, sorted and
  comma-separated, with `msg` for the message.
- Redaction replaces text and evaluates nothing (`LOG-R9`), and a debug
  package applies it again. The owned audit path of `LOG-S6`, which keeps
  every supplied value, is the one write path it leaves alone: the runtime
  builds those records from names, outcomes and digests. Records an earlier
  runtime stored keep what it stored.

Held by: `go/service/store/redact_test.go` and `go/service/redaction_test.go`.


### Identity

Attribution is two problems, not one: what a process says about itself, and
what something else establishes about it. Keeping them in one field assumes
there are exactly two answers and that the second settles it, and a relay
makes both assumptions false — a record travelling client, local service,
aggregator is identified by the aggregator's kernel as *the local service*,
and the original author disappears.

**[LOG-I1] Identity is an ordered chain, one attestation per hop, counting
from the writer.** Hop 0 is the process that wrote the record; hop *k* is
what the *k*-th receiver established about the party that handed it the
record. The subject of hop 1 is the writer; the subject of every later hop
is a relay.

**[LOG-I2] Self-claimed, never verified.** The writer's own attestation
MUST name the mechanism `self`. A reader MUST NOT treat it as verified. It
is recorded anyway: almost nothing is lying, and when something is, the
claim is the evidence.

**[LOG-I16] Unclaimed hop for an unattributed arrival.** A record that
reaches a receiving service with no chain MUST get an explicit unattributed
hop 0, `unclaimed`, in front of the service's stamp. The hop MUST NOT be
verified, and carries -1 for every numeric identity and nothing else, and
the record gains the attribute `logging.writer_claim = absent`. Hop 0
belongs to the writer (`LOG-I1`); without this hop the service's stamp
would sit at hop 0 and the attestation about the writer would never be hop
1 (`LOG-I7`). Refusing the record would drop a line because its writer said
nothing about itself, which `LOG-S3` and `LOG-S6` do not allow a sink to
do. The inserted hop says why the record is unattributed (`LOG-I9`,
`LOG-I12`), it is not the writer's claim (`LOG-I2`), and a chain the writer
did send is kept as it arrived (`LOG-I4`).

**[LOG-I3] Mechanism, not party.** An attestation MUST name the mechanism
that answered, and MUST NOT name the party. A reader that does not
recognise a mechanism treats the attestation as unverified rather than
guessing what it meant.

**[LOG-I4] Nothing is ever removed from the chain.** A claim MUST survive
every contradiction, including one this module believes to be false,
because the contradiction is the signal worth alerting on and this is not
the module with enough context to adjudicate it.

#### What the wire can say, and what it cannot

An attestation's `verified` field is the assertion of the party that
appended it: *I established this rather than copied it*. On the wire a
genuine stamp and a forgery are the same bytes.

**[LOG-I5] An upstream party's assertion that it verified something is
evidence received by a receiver, not verification established by it.** A
wire-level `verified` MUST be preserved as an attributed claim, and stands,
to the receiver, as an assertion at most. Nothing is stripped on send or on
accept.

**[LOG-I6] A receiving service appends what it independently established
about its immediate peer, as a new hop, and overwrites nothing.** The hops
in front of it are still there, whatever they assert.

**Claimed verification is kept separate from the receiver's trust
assessment.** What a hop is worth to a reader is its *standing*, and there
are four:

| standing | what it means to the assessor |
| --- | --- |
| `claimed` | the hop asserts no verification: the writer's own claim |
| `asserted` | the hop asserts it was verified, and nothing the assessor trusts stands behind that. A forged stamp and a genuine stamp from an unauthorised relay both land here |
| `vouched` | verified through an explicit mechanism the assessor holds — an authorised relay on a trusted path, or evidence bound to the record |
| `established` | the assessor made this attestation itself |

The first two read the wire; the last two are the assessor's own
conclusion. This is RFC 8601's shape — an `Authentication-Results` field
records the checks its own boundary ran, and a result that arrived from
outside that boundary is a claim however it is labelled — and RFC 9440's
for a forwarded client certificate: an origin believes the `Client-Cert`
field only from a proxy it has authenticated. Divergences records the one
declared departure from RFC 9440 §2.4 this shape takes.

**[LOG-I13] The assessment starts from an anchor the assessor holds outside
the record.** The anchor MUST be the attestation the assessor established
itself, never anything read off the wire; with no anchor, no hop stands
above `asserted`. This is the trust anchor of RFC 5280 §6.1.1, delivered
out of band. A receiving service's anchor is the stamp it just appended; a
reader of a file no service wrote has none, and gets claims back, which is
exactly what a file can attest.

**[LOG-I14] From the anchor the path is walked downward.** A hop stands
`vouched` through an authorised relay only when the trusted hop above it
describes a party the assessor's policy authorises to attest the hops
beneath it. Being on the path is not being allowed to vouch: this is the
`cA` basic constraint of RFC 5280 §4.2.1.9, and certification path
validation, §6, is the walk. A genuine stamp carried by a relay the policy
does not name stands `asserted`, the same as a forgery — the receiver has
no basis to tell them apart, and says so rather than guessing.

**[LOG-I15] A hop bound to the record under a key the assessor holds
stands `vouched` with no path at all.** A binding that fails — a key the
assessor does not hold, or a record altered after the binding — stands
`asserted`. The binding covers the record's content and the chain up to
and including the bound hop, so a message, an attribute, a level, the
writer's claim or the bound subject changed afterwards breaks it. DKIM (RFC
6376) is the ancestor: evidence travelling with the message, verifiable
without trusting what carried it. The key is symmetric, HMAC-SHA256;
Divergences records that departure. The bound
bytes are the record as canonical JSON — keys sorted, no HTML escaping, no
trailing newline — which is RFC 8785's shape for the ASCII this module
writes and is **unproven against a second language** beyond it.

**[LOG-I7] The author is the attestation about the writer — hop 1 — and
only when the path from the anchor reaches it.** If only the immediate peer
is established, the author is unverified.

**[LOG-I8] The relay is the assessor's immediate peer: the hop it
established itself.** In a chain of one, author and relay are the same
answer, and the distinction is the whole reason the chain is kept.

**[LOG-I9] A record nothing has vouched for is unattributed, and says so.**
It is not read as the writer's claim promoted for want of anything better.

**[LOG-I10] A dispute compares claims about one subject.** The writer's
claim stands against the attestation about the writer, and a dispute is
resolved only when that attestation stands `vouched` or `established`;
both halves stay on the record. A process claiming to be the init system
while the kernel reports an ordinary account running an ordinary binary is
the interesting case. A relay carrying a different pid or host from the
writer is expected, not a dispute; and a contradiction the receiver has no
basis to trust is an unverified author, which is a different answer.

**[LOG-I11] An unestablished numeric identity is -1, never 0.** Zero keeps
its real meaning: a provider that could not determine a user id must not
be indistinguishable from one that determined the superuser.

**[LOG-I12] Where the platform's attester cannot answer, the record
records that it could not.** The line stays unattributed for a stated
reason rather than looking unattributed for an unknown one.

**What each attestation field carries.** `program` is the name a party
gives itself; the writer's `self` claim at hop 0 carries it. `exe` is the
executable path the attesting mechanism resolved for the party it
established: `so_peercred` reads it from the process table, `identity/<os>`
from the receiving boundary's program evidence. A receiving service's own
stamp leaves `program` empty, because a name is a claim and a stamp holds
only what its mechanism established. `user` is the account name or the
Windows SID; `uid` and `gid` stay -1 where the platform has no numeric
identity (`LOG-I11`). Readers compare the writer's `program` with the
stamp's `exe` as claim against evidence (`LOG-I10`) and never copy one into
the other.

#### What this design cannot refuse, stated

An authorised relay can forge anything beneath it, the way a certification
authority can. Authorisation is the policy's statement that it accepts
that. And a relay that is authorised by identity is authorised for the
hops it carries on a channel the receiver's kernel mediated; a record that
passes through a party the receiver does not trust, or rests in a store
between the stamp and the reader, needs the bound evidence of `LOG-I15`,
and this module has no transport yet on which that case arises.

### Pages

**[LOG-P1] Removed in 0.9.0.** The separation a file sink reported was
removed with the local sink and its file and socket providers.

**[LOG-P2] Removed in 0.9.0.** As `LOG-P1`.

**[LOG-P3] Removed in 0.9.0.** As `LOG-P1`.

**[LOG-P4] The logging service attests every caller through the platform.**
It binds every caller through [Program](https://openabstractions.github.io/reference.html#concept-identity.listener-program-need) proof on Windows, Linux and macOS
(`go/service/service.go`, `receiver.Write`) and appends what the platform
established as the record's next hop.

#### Retained-history pages

`logging.thrift` also defines `HistoryReader` and `HistoryObserver`, and
their bounded `Page` result. These services read through the selected
provider. The application supplies an opaque cursor and limits; the
provider selects history storage and retention. Reading requires
receiving-side Program evidence and the service account. Caller-supplied
record attestations remain claims. Authorization precedes provider access.

An empty cursor begins at the earliest retained record. The cursor word
`end` (`history_cursor_words`) begins at the current end of retained
history: a read returns a page with no records, `at_end` true and the
continuation at that end, and an observation fixes that end when the call
begins and returns only the records appended after it. A follower starts
there without paging through retained history. A provider never issues a
cursor word as a continuation, and a refusal returns the word unchanged. A
successful page preserves append order, returns at most 256 records and at
most 65,536 generated record bytes, and supplies its continuation.
Requested limits must be positive and within those caps. The encoded RPC
envelope may add framing/indentation overhead; the shared transport also
bounds the complete response. `at_end` describes the observed end for that
call. Repeating the continuation can reveal later appends.

A gap, invalid limit, unavailable history, corrupt record or oversized
first record returns its typed outcome with no records and the original
continuation. The caller explicitly chooses an empty cursor to restart
after a gap. A refusal never skips a record. The first record must fit the
requested byte budget to make progress.

The current FileSink provider reads its existing append-only history under
the same mutex as its writes. Cursors identify an open sink instance;
reopening invalidates them and retained records remain available through an
explicit fresh read. Detected file replacement or truncation returns
`gap`. External in-place rewriting is outside this provider's supported
append-only lifecycle: same-inode truncate-and-regrow between reads cannot
be reliably detected. The service-owned retained provider serializes rotation,
collection and reads with that writer mutex. Retained segments preserve cursor
positions; removal of unread history returns `gap`. Native providers supply
resolved byte/age policy through `OpenRetainedFileSink` and `SetRetention`.
There is no application-facing retention mutation API. Complete retention/replay
subscriptions remain implementation work.

The read response confirms retrieved history. The `Sink` interface's
`Write` remains one-way and confirms transport submission only. A stopped
or write-only provider cannot establish history availability. Runtime
registration advertises the reader only for a provider implementing it; a
logging host stopping withdraws both contracts. The Go sink, reader and
observer wait the runtime's default call budget (`ipc_default_call_budget_ms`,
five seconds) per call unless the transport or the call's context sets
another limit. A history policy answers within that wait: the installed runtime
bounds its rights decision to 500 ms and answers `policy_unavailable` past
it. Caller waiting cancellation uses shared IPC and does not cancel
accepted writes. Filesystem operations remain subject to OS completion; the
client waiting budget does not promise an interruptible filesystem call
inside the provider.

#### Scoped application history

`ApplicationHistoryReader` (`abstraction.logging/reader@2`) and
`ApplicationHistoryObserver` (`abstraction.logging/observer@2`) read the
account's service-owned retained OA application records. A request explicitly
selects `one_app` with a clean native subject program, or `all_apps` with no
program. All apps includes present and future programs whose records this
account's owning OA logger receives. Native operating-system sources retain
their separate source-reader API and exact source resources.

**[LOG-P5] Emitter identity.** The receiving logger derives account, subject program and captured
file identity from its Program-proven caller. Its private persisted emitter
stamp remains outside the public `Record` and its shrink ladder. Trusted
in-process runtime events use the same owned append boundary with the runtime's
captured self identity. Submitted identity chains, attributes, job names and
native producer claims supply no emitter authority. Generated decode/reencode
discards an incoming reserved stamp. Legacy unstamped rows and other-account
rows are excluded from @2; @1 retains its existing coarse record projection.
Shared/adopter-owned append files supply no authoritative app attribution and
do not advertise @2. Invalid private stamps in owned history return `corrupt`.

**[LOG-P6] Target checks.** One app checks the typed application-log target; all apps additionally
checks explicit collection admission. Rights owns selector matching and block
precedence. The logger supplies retained concrete emitter evidence to one quiet
final `CheckBatchFor` snapshot. Per-emitter refusals filter members; selection
or collection refusal ends the call. No policy callback runs with the provider
mutex held. Legacy whole-history checks use the shared compiled overlap helper:
an intersecting live typed block conservatively refuses the coarse call. Typed
app checks import applicable legacy history blocks. This overlap imports blocks
only; an old history permit grants no new app-log selector.

**[LOG-B1] A box is an emitter.** A record from a boxed caller carries its
box subject as the emitter (LOG-P5, identity ID-O1). No launcher captures a
boxed program's output yet; one that does stamps its lines with the box
subject (logging ruling A9). The box reads its own records, and
the person reads every box's. Another caller reads a box's records under LOG-P6
with a rule naming that box. A box names only a box as a one-app target: the
service never prepares a target from a path a box names, and answers
`forbidden`. The boxes of one app share one budget (daily bytes, rate and
quota), counted on `box:<app>` and kept apart from the app outside a box.
The system's log sources (`source-reader@1`) are an operator read: a box is
refused `forbidden` and its catalogue lists each source as permission denied.
So is every application's whole history (`reader@1`): a box is refused
`forbidden` before any policy runs. A box never names an application-log
target in a rights check or a permission request: preparing one reads the
file it names (rights `ResourceProfile.ReadsLocalFiles`).
Tests: `TestBoxesOfOneAppShareOneBudget`, `TestABoxSubjectIsACallerStamp`,
`TestABoxNeverReadsTheSystemsLogs`, `TestABoxNeverReadsEveryApplicationsHistory`,
serve `TestBoxedProgramsReachTheRuntimeAsTheirBoxes` (each box writes a record
and reads it back; the other box and the image outside a box read nothing of
it).

**[LOG-P7] Page bounds.** Each call copies at most 256 physical rows and 1 MiB from one observed
retained-history position before target filtering. Outgoing distinct emitter
checks stop before exceeding the shared 256-resource limit or the actual encoded
1 MiB `CheckBatchFor` frame, including the caller and selection admission.
Exclusion precedes the returned 1..256 record and 1..65536 encoded-record-byte
quotas. Empty pages may advance through excluded or blocked rows while
`at_end` remains false. An included first record exceeding the returned byte
budget yields `record_too_large`; excluded records consume no returned quota.
The owned physical scanner recognizes complete larger audit rows while they
fit the same 1 MiB scanned-work budget. A first physical row exceeding that
budget yields `record_too_large`, with no partial-row cursor, corruption or
end status; after earlier complete rows the oversized continuation remains
for the next call. Public reader and observer `max_bytes` stays 1..65536.
Oversized included audit rows may therefore be unavailable through these
published profiles. These profiles retain their audit-browsing availability
limit and native source-reader bounds.

**[LOG-P8] Sealed continuations.** Continuations are sealed to this host instance, caller, account,
selection, captured target and physical retained position. Resumption uses
captured target evidence and never reopens today's image to reinterpret old
rows. A changed selection, tampering, host restart or removed unread history
returns `gap` without records or cursor movement. The final batch snapshot is
the authority linearization point; later revocation affects the next batch.
The cursor grants no authority lease. `Observe` scans once, waits once only
at an empty physical end, then scans once more and checks a fresh final batch.
Wait remains within 0..30000 ms with bounded waiters and disconnect cancellation.
Selection admission is checked even for an empty or wholly excluded page.

`ReadComplete` answers `gap` without records or cursor movement when the store
knows of a gap anywhere in retained history at the end of the scan. The gate
rechecks the caller's rights before returning that output. A full read starts
with an empty cursor and returns `page` on every continuation through `at_end`.
It covers the selected app's retained rows as read by those pages. Rows already
removed by the app's quota lie outside that history.

**[LOG-P10] Retained usage.** `HistoryReader.Usage` uses the same native
admission and history-read authority as `Read`, rechecked before delivery.
An available answer reports retained physical record bytes and effective active
size/age budgets. An absent budget means known unlimited; a present limit's
value of zero means zero. `max_use` is bytes and `max_retention_ms` is
milliseconds, each using explicit optional scalar presence.
Unknown budgets return
`unavailable`. The optional oldest time is the first retained record's time in
append/Read order, absent for empty history. A malformed first retained row
returns `corrupt`; no usage values accompany a refusal. Providers bound the
first-record read and keep retention and cleanup ownership. An earlier reader@1
may return `unknown_method`; a caller reports usage unavailable. Existing
Read-only native providers keep their Read capability and return unavailable
for Usage.

Tiered usage counts the active file's physical size, including a member
that may be saved. If the file size cannot be read, it counts the known
bytes plus the full attempted member. An unopened active writer leaves
completed saved bytes available to Usage. Oldest uses readable saved
rows from this run. Bytes with no readable saved row return `unavailable`.

**[LOG-P9] Records about the caller.** `ReadAboutCaller` returns the
records the receiving runtime wrote about the proven caller's own requests,
from `since` onward. The subject is the bound caller and never an argument.
A trusted in-process writer stamps such a record with the caller's program in
a private subject field beside the emitter stamp; the public `Record` is
unchanged, IPC and shared-file writers never set it, and earlier readers ignore
it. The runtime stamps its inference request records for a local proven caller
and the application command audit for the subject the call was decided for. A
subject relayed by a paired runtime is not a proven local caller and stays
unstamped. Admission is `abstraction.logging/history.read` on
`abstraction.logging/caller-log@1`, whose one target is the rule subject itself;
it grants no one-app or all-app application history, and an earlier
whole-history block covers it. Bounds, sealed cursors and `gap` follow LOG-P7
and LOG-P8; the cursor also binds `since` and the read mode. A read with an
empty cursor seeks to `since`: it skips retained segments last written before
it and positions inside the next segment by the instant the sink wrote each
row, starting one minute early, and still filters each row by record time.
A time seek visits a segment whose index is held back even if its native
write time is earlier than the requested window.
Every row a retained sink appends, attributed or not, carries a private sink
instant; earlier readers ignore it. The sink writes it under its append lock,
nondecreasing in file order and continuing after a restart from the newest
instant written, so a writer's record times cannot move the position. A row
without the instant, written by an earlier runtime before the first stamped
row, is placed by its record time. Records the engine writes
under its
own program stay under application-log@1. Held by:
`go/service/caller_log_test.go`, `go/service/store/seek_test.go`, `abstraction-facade/go/grants/caller_log_test.go`,
`serve/runtime_inference_log_test.go` and `serve/application_v3_gateway_audit_test.go`.

`ApplicationLogPage` uses the closed `HistoryPageOutcome` vocabulary. Selection
or collection policy denial returns `not_permitted`; a rights check that cannot be
obtained returns `unavailable`; invalid semantic bounds or selection returns
`invalid`. Business refusals contain no records, preserve the supplied cursor
and set `at_end` false. Caller identity and framing failures use the reply error
channel. `Page`, `PageOutcome`, `reader@1` and `observer@1` retain their published
wire shape and legacy refusal behavior.

**[LOG-P11] Reading memory.** `reader@2` `ReadMemory` reads the
runtime's memory rings (LOG-S16) under architect ruling A3 of 2026-11-22:
memory reads are a `reader@2` method, and a page holds at most 256 records
or 1 MiB. It is additive under CONV-V1; an earlier `reader@2` answers
`unknown_method`.

- A page holds records of one application or of all, every level, oldest
  first in the order the runtime admitted them. `memory_only` keeps only
  records the store held in memory alone at admission, so a reader that
  also reads retained history sees each record once.
- Bounds are 1..256 records and 1..1048576 encoded Record bytes. The reply
  also fits one default IPC frame, so a page may stop short of `max_bytes`
  with `at_end` false. Ring scans are bounded; an empty page that advances is
  progress.
- An empty cursor starts at the oldest record held. `end` fixes the current
  end. At an empty end the call waits up to `wait_ms` (0..30000) for a record
  to enter a ring, then reads once more; cancellation ends the wait.
- `missed` reports that records of the selection left memory after the
  supplied cursor and before the page; the page continues from the oldest
  record still held. A cursor binds caller, selection, captured target and
  the memory instance; after a runtime restart it returns `gap`. A memory
  cursor given to `Read` or `Observe`, or a history cursor given to
  `ReadMemory`, returns `gap`.
- Admission (architect ruling A7, owner choice O3): the selection and every
  distinct emitter are decided as LOG-P6 decides them for `Read`, and an
  old history permit grants no app-log selector.
- A program reading its own records needs no rule: a one-app target whose
  program is the caller's Program-proven program, compared by file
  identity. The target string only selects, and the emitter filter returns
  only rows stamped with that program, or with its file key. A replaced
  executable at the same path follows the captured identity rules, as rights
  does, and reads the earlier binary's rows. A shared interpreter is
  excluded, since every script it runs is the same program (RIGHTS-R22).
  This applies to `Read` and `Observe` as well. The runtime's own program is
  matched by the serving runtime process, by process id and creation time,
  and another process of its image is an ordinary program (ruling of
  2026-11-27).
- The person reads every application's records in memory through their own
  log viewer. The runtime names it: an admitted Panel image, by file
  identity, whose `reader@1` whole-history read is permitted, which a typed
  application-log block refuses (LOG-P6). Other operator programs, the CLI
  among them, read memory only for their own program or under an
  application-log rule, since memory records exist in no file the caller
  could read itself (ruling O3, 4a). The ruling is rechecked after every
  wait and before records return.
- The person's own log viewer also reads the runtime's own records through
  `Read` and `Observe` under the same admission and recheck. No other target
  is admitted this way.
- `missed` reports only applications the caller may read.
- A provider without memory rings returns `unsupported`.

Held by: `go/service/store/ring_read_test.go`,
`abstraction-facade/go/runtime/log_memory_read_test.go`,
`serve/logs_memory_test.go`, `serve/logs_memory_panel_windows_test.go`,
`serve/logs_panel_runtime_windows_test.go` and `monitor/logging_memory_test.go`.

**[LOG-P12] Private values.** An attribute whose key ends `.private` is
stored as written and reaches only the record's emitter and the person's own
log viewer (ruling O4 of 2026-11-22). The service removes it from the record
on every other read: `reader@1` `Read` and `observer@1` `Observe`, which name
no emitter, and `reader@2` `Read`, `Observe`, `ReadAboutCaller` and
`ReadMemory`. The emitter is compared by file identity as `LOG-P11` compares
a caller's own program; a shared interpreter reads no private value this way.
For records the runtime's program emitted, the emitter is the serving runtime
process, and another process of its image is an ordinary program on every read
path, `view@1` and `package@1` included.
The person's viewer is the one `LOG-P11` names. Held by:
`go/service/redaction_test.go`, `go/service/serving_test.go` and
`serve/logs_runtime_image_windows_test.go`.

**[LOG-P13] The runtime's own records.** The runtime is an emitter. Its
services write their records as the runtime (LOG-P5). A one-app target whose
program is the runtime's own program, compared as LOG-P11 compares it, is
admitted for a caller permitted `abstraction.logging/history.read` on the
exact resource `abstraction.logging/runtime`. The admission covers reader@2
`Read`, `ReadComplete` and `ReadMemory`, observer@2 `Observe`, view@1 rows
whose emitter is the runtime, and a package@1 that names the runtime's
program. It is rechecked after every wait and before records return. On a
kept agent connection the subject is the enrolled agent; the shared gateway
image is never a subject. A box is refused `forbidden`. A deny on
`abstraction.logging/runtime` or on `abstraction.logging/history` refuses
every reader of these records, the person's viewer included. LOG-P12
applies: the reader receives no `.private` value. An application-log@1 rule
naming the runtime's program is deprecated, admits as before, and is
removed in 0.10.0 after the rights migration rewrites it as the plain rule.
Held by: `go/service/runtime_log_test.go`,
`serve/runtime_log_connect_windows_test.go` and
`mcp-gateway/gateway/logs_runtime_view_test.go`.

Native Go clients and facade resolvers request exactly @2 and validate its
bounded empty-progress pages. Resolution never falls back to @1. Generated
bindings expose the same wire operations in the other supported languages.
Reads and final batch checks stay quiet. A caller explicitly requests consent
through `abstraction.asks/permission@1`; Panel can manage the same typed rules.
The selector's first-use metadata describes eligibility for that explicit
permission request. It promises no automatic popup on `Read` or `Observe`.
Legacy whole-history first-use remains suppressed.

The Go adoption path is to resolve `ResolveLoggingReaderV2`, select a
program through `ApplicationLogTarget{Selection: ApplicationLogSelectionOneApp,
Program: program}`, and read its bounded page. When consent is needed, the
caller builds its explicit permission selection with action
`abstraction.logging/history.read`, resource profile
`abstraction.logging/application-log@1`, and selector `one` whose document
is the generated encoding of `ApplicationLogResource{Program: program}`. The document contains only
the requested program; the trusted Rights owner captures its key. An `all`
selection contains no target document and explicitly includes the receiving
account's present and future OA emitters. After consent, the caller retries
the same exact @2 read. Panel can remove the rule or install a narrower block;
the next page checks the new shared policy revision.
The canonical application-log target document is bounded to 16 KiB, matching
the shared Rights target boundary; oversized requested or persisted targets
are refused by the owning profile.

#### Native operating-system sources

`logging.thrift` defines `SourceReader` at
`abstraction.logging/source-reader@1`. It reads one fixed, read-only native
source per call. A source ID is a stable identifier supplied by the runtime;
it is never a path or a caller-provided native query. `Sources` returns the
fixed source catalogue with outcome `catalog` and each source's current availability.
A catalogue-level refusal has no entries. An unavailable policy check returns
the aggregate outcome `unavailable`. `available`
means that the native query facility is present under the granted source
scope. It does not promise complete capture. A later read may still receive
an operating-system refusal. The descriptor lists known retention,
native redaction, collection-policy and native-access limitations; missing
metadata is `visibility_unknown`. `SourceLimitation` is descriptive data; readers
preserve unknown limitation words for display. `SourceAvailability` controls
usability and rejects unknown words. An empty successful page establishes no
match in the source's visible retained data. It does not establish that no
event occurred.

The initial source IDs are `windows/application`, `windows/system`,
`windows/security`, `linux/system-journal`, `linux/user-journal` and
`macos/oslog`. They remain in the catalogue on every platform; sources without
a platform adapter report `unsupported`. A native query that finds an
operating-system access refusal reports `permission_denied`. A source
descriptor does not probe protected log content.

`macos/oslog` reads the unified log through `/usr/bin/log show --style
ndjson` at its default, error and fault levels. Its cursor holds the last
entry's time in microseconds, the number of entries read at that time and a
hash of them. A read that no longer finds those entries, because retention
removed them or the log changed, returns `gap`. Entries follow their
wall-clock time; an entry stamped earlier than the cursor's time is skipped.

Each source read is authorized before the native adapter is probed or called.
It uses the existing exact action `abstraction.logging/history.read` with the
source-specific resource `source:<id>`. The separate resource prevents an
existing grant for `abstraction.logging/history` from granting OS-source
access. A denied catalogue entry has availability `permission_denied` and
causes no native access attempt. A policy-denied read or current-end operation
returns the typed outcome `not_permitted`; an unavailable rights check uses
`unavailable`. A known native access denial returns `forbidden`. Native access
remains subject to the operating system's
own permissions and entitlements.

`SourceReader.Read` accepts only a fixed source ID and is bounded to 1..256
entries and 1..65,536 encoded `SourceRecord` bytes. A source adapter receives
the caller context and these limits and must stop work when the context ends.
An empty cursor starts at the oldest currently visible retained entry. A
bounded page may require repeated reads before reaching the current end;
recent-only tailing is a separate capability. The native source may refuse a
read even when its query facility is present.
Each cursor binds both the source ID and that reader instance. Reuse for a
different source, reader restart or lost retention returns `gap`, no records
and the original cursor; the caller explicitly restarts from an empty cursor.
`SourcePage` uses `HistoryPageOutcome`; invalid semantic bounds return `invalid`.
Refusals contain no records, preserve the supplied cursor and set `at_end` false.
Identity and framing failures retain the reply error channel. Pages preserve the native source's order.
The API promises neither cross-source ordering nor observation/subscription.

**[LOG-N1] A protected native page, once per approval.** On Windows, when
the runtime has a trusted elevated helper (abstraction-facade FAC-H2),
`windows/security` is a protected source. A `Read` the caller is permitted, by
the exact `history.read` on `source:windows/security` checked before and after
as above, whose native query the unelevated runtime is denied MUST NOT be
retried elevated by the runtime itself. It admits the system-access question
(abstraction-asks ASK-S1) for this program, source, opened native cursor and
bounds, and returns the typed outcome `os_authorization_required`. Once the
person answered `once`, and until the helper's page arrives within the claim
window, the same read refuses with `os_authorization_pending`. The helper runs
the same Windows adapter for the Security channel alone, with the same fixed
arguments and bounds; it reads the channel through the Event Log API
(`wevtapi.dll`) in its own process and starts no child. Its page is held in memory for at most 120 seconds,
validated, sanitized and sealed by the same rules as an adapter's page, and
returned once, to the same program, for the same source, cursor and bounds;
the caller's final source right is checked before it is returned. Nothing
protected is written to disk, and a restart drops a held page. An answer of
`refuse` or `never`, and a page the helper reports natively denied, refuse with
`forbidden`; an expired approval admits a new question at the next read.
Without a trusted helper (a per-user installation, a development layout,
macOS or Linux) the denial stays `forbidden`, and no question is admitted. All
protected waiting states and refusals preserve the requested cursor and return
no records; callers retry the same bounded operation after its existing approval
or helper state changes.
`StartAtEnd` is unprotected. Tests: `TestProtectedSourceRead`,
`TestProtectedSourceRefusals` (go/service).

`SourceReader.StartAtEnd` is an explicit cursor operation for callers that want
to begin after the currently observed end. It checks the same source-specific
right before native access and again before returning the sealed cursor. It
returns no records; a source with no safe native current-position operation
returns `unsupported`. An empty source still returns a valid sealed baseline,
so a later `Read` from that cursor can return entries appended afterward. When
there was no native entry to anchor the baseline, retention loss before the
first read may be undetectable. Restart and detectable retention loss return
`gap`. This operation does not watch, subscribe, or promise complete event
capture.

`SourceReader.FollowSource(cursor, wait_ms)` is `Read`'s form that waits
(ruling 49.8). It takes a cursor `Read` or `StartAtEnd` returned, which names
its source, and returns the entries after it under `Read`'s largest bounds as
soon as there are any, waiting at most `wait_ms` (0..30000) on the platform's
own notification for that source. The source-specific right is checked before
native access and again after every wake. A wait that ends with no entries
returns `page` with no records, `at_end` and the supplied cursor. A source
whose platform offers no notification answers the entries it already has, as
`Read` does, and otherwise `unsupported`. An earlier
source-reader@1 service answers `unknown_method`.

A `SourceRecord` reuses the common `Record` for normalized time, level,
message and string attributes. Its `Record.identity` is empty. Native provider
and process fields travel in the separate `ProducerClaim`, which has no
verification field and never represents the authenticated OA caller. No
native claim is promoted to OA identity. Adapters remove known secret-bearing
structured fields before returning an entry. Native message text may itself
contain sensitive content; this service makes no universal redaction claim,
and the caller needs the exact source right to receive it. A source read is a
direct bounded access; `Sink.Write` remains one-way and provides no checkpoint
acknowledgement for copying external records.

### The unified view

One view of every log the reader may read: OA's own records and the
operating system's logs, merged by time (architect ruling C3 of 2026-11-23
and decisions/RULING-2026-11-23-logging-package-view.md, section 4; stage
L7). The service is `abstraction.logging/view@1`, `ViewReader`.

**[LOG-V1] One selection, two reads.** A `ViewSelection` names programs
(empty: every program the reader may read), fixed native source ids, whether (`include_oa`)
OA records are included, a lowest level, a text and a window from `since` to
`until` (absent: now). `include_oa` false with no sources is `invalid`. `Read`
returns up to `max_rows` (1..256) rows newest first from `until` toward
`since`; `next` continues toward earlier rows. `Observe` returns the rows
after its cursor, oldest first, waiting up to `wait_ms` (0..30000) for one;
an empty cursor starts at the current end, and its continuation is
`follow`. Every `Read` page also carries `follow`, the `Observe` cursor at
the end as of that read. A page fits one default IPC frame and may hold
fewer rows than asked while `at_end` is false: the service stops scanning
at the caller's deadline less a reply margin. Both methods are local.

**[LOG-V2] Each row under its own right.** An OA record is admitted as
`reader@2` admits it: the reader's own program needs no rule, the person's
own log viewer (`LOG-P11`) reads every program, and every other emitter is
decided by `application-log@1` with its blocks. A native row is admitted by
`history.read` on `source:<id>`; the person's own log viewer reads every
source except `windows/security`, which stays under its own right and
`LOG-N1`, and a boxed program reads no native source (`LOG-B1`). A named
program or source the reader may not read is listed in `refused`, decided
from rights alone; programs reached through an empty `programs` list are
never listed. Rights are decided again on every page and every wait; no
decision is kept across them; a decision that cannot be obtained makes the
page `unavailable`, never a refusal. A box naming a program path gets it
refused without the path being opened, and a box with an empty `programs`
list reads its own records.

**[LOG-V3] What a row shows, and what a filter matches.** A row is a
`ViewRow`: `source` `oa` with the attributed `program`, or a source id with
its untrusted `ProducerClaim`, and its `tier` (`memory`, `disk` or
`native`). OA records carry `LOG-S19`'s redaction and `LOG-P12`'s private
rule; native rows are redacted with the same catalogue. A native row's level
is its platform severity on OA's scale (error 8, warning 4, info 0, debug
-4), in the view and in a debug package alike; a source reader keeps the
platform's own scale. `min_level` and
`text` (1..256 bytes, any case, on the message and attribute values)
match only what the reader receives, so a search never matches a value the
row would not show. Crash records (`LOG-S18`) and error-context records
(`LOG-S16`) keep their attributes, which a viewer marks.

**[LOG-V4] Cursors fail open.** A cursor is sealed to the caller, the
selection's digest and per-source positions: for `Read` a time boundary and
the count of rows of each source already returned at that instant; for
`Observe` the memory rings' instance and sequence and each native source's
own cursor. A cursor sealed for another caller or another selection is
`invalid`. A cursor an earlier runtime sealed, and a position that no longer
resolves after a restart or a retention change, continue from the time
boundary, or `until` for a cursor that cannot be read, or the current end
for `Observe`; the page's `gaps` names each source that may have lost or
repeated rows, and the service writes one log line. The outcomes are
`page`, `invalid` and `unavailable`; `forbidden` is reserved and never
returned, since every caller reads at least its own records.

The Panel's Logs page and `openabstractions logs` read through `view@1`.

Held by: `go/service/view_windows_test.go` and `go/service/view_test.go`.

### Debug packages

A debug package is one zip a person or an application hands to whoever helps
them, prepared by the logging service (architect ruling C2 of 2026-11-23,
stage L10). The service is `abstraction.logging/package@1`, `Packager`.

**[LOG-K1] Prepare, then Read.** `Prepare(PackageRequest)` names up to 32 programs,
or all programs the caller may read with `all_programs`, a window of at most
`package_window_ms` (7 days) from `since` to `until`, fixed native source
ids, and whether to include private values. It answers at once: `accepted`
with an id; `invalid`; `busy` when the caller has two packages in
preparation or four kept, or the service four in preparation or sixteen
kept (the person's own log viewer is never refused by the service-wide
counts); `unavailable` when the store keeps no history; or `forbidden` when
the caller may prepare no package at all, a boxed program (`LOG-B1`). A
caller whose every requested item is refused still gets `accepted`; the
manifest lists the refusals. The service prepares the package in the
background, bounded to 10 minutes. `Read(id, offset, wait_ms)` waits up to
`wait_ms` (0..30000) while the package is preparing and answers once:
`preparing` only when the wait expired, then chunks of at most
`package_chunk_bytes` (64 KiB) with `offset`, `total` and `eof`; `failed`
when preparation ended without a package; `unavailable` when the file could
not be read now and a retry may succeed; `invalid` for an offset outside the
package or a wait out of range. There is no job record and no Activity row
(decisions/RULING-2026-11-23-logging-package-view.md, section 1). Both
methods are local (`remote = "local"`).

**[LOG-K2] Format `oa-debug-package` version 1.** A zip written with Go's
standard library:

- `records.ndjson`: every record of the window as one `ViewRow` per line,
  the generated JSON on one line, in time order. `source` is `oa` for an OA
  record, with `program` the program the runtime attributed it to, and the
  source id for a native row, with its `ProducerClaim`. `tier` says where it
  was read: `disk`, `memory` or `native`. Persisted records and memory-ring
  records that stayed in memory both appear, each once; error-context rows
  (`LOG-S16`) carry their marks.
- `crashes/NNNN.json`: each crash record (`LOG-S18`) again as one `ViewRow`.
- `manifest.json`, written last: the generated `PackageManifest` with the
  window, the preparation time, the runtime's version, the operating system,
  each requested program and source as `included` with its record count,
  `refused` or `unavailable`, record counts by kind (`records`, `crashes`,
  `context`, `native`), gaps, redaction counts by kind (`secret`, `private`,
  `home`) and the size and SHA-256 of every other member.

**[LOG-K3] Each item under its own right.** `all_programs` selects the
programs the caller may read; a program it may not read is neither listed
nor counted. A program the caller named and may not read is listed as
`refused`, decided from rights alone before any record is looked at, so the
state says nothing about its activity. A named program is decided as a
one-app `reader@2` `Read`: the caller's own program needs no grant, the
person's own log viewer (`LOG-P11`) reads every program, and every other
program is decided by `application-log@1`, whose per-emitter blocks then
apply to its records. A named native source is decided by `history.read` on
`source:<id>` and listed as `refused` when the caller may not read it. The
person's own log viewer reads every source except `windows/security`, which
stays under its own right and `LOG-N1`. Records of another account are never
included (decisions/RULING-2026-11-23-logging-package-view.md, section 3).

**[LOG-K4] Redaction again.** The service applies `LOG-S19`'s catalogue to
every record again, which covers records an earlier runtime stored. A value
under a key ending `.private` is dropped unless the requester is the
record's emitter, or the requester is the person's own log viewer and asked
for private values. The account's home folder in any text becomes `~`. The
manifest counts each kind.

**[LOG-K5] Kept one hour, read by the requester alone.** The package is a
file in the service's own folder, `<history file>.packages`, which the
service keeps a plain folder: a link or junction in its place is removed,
never followed. It is deleted `package_kept_ms` (one hour) after it is ready
or failed, when the runtime stops, and at the next start; the folder is
swept of the service's own file names alone. Only the program and account
that prepared it read it; any other caller gets `unknown` for its id, which
never discloses that the package exists. The Panel's Save in the Logging
section and `openabstractions logs package` write it where the person
chooses; the CLI never replaces an existing file.

**[LOG-K6] Reserved attribute keys.** These keys are reserved for the
service and for attachments (0.9.1, stage L10b): an application writes them
only as their definition says.

| key | meaning |
|---|---|
| `logging.context` | `before_error`, `after_error` or `context_other` (`LOG-S16`) |
| `logging.context.anchor` | the ERROR a context record belongs to (`LOG-S16`) |
| `logging.redacted` | the keys redaction replaced (`LOG-S19`) |
| `logging.truncated` | `true` on a record whose message or an attribute value a writer or the service cut to `max_message_bytes` (`LOG-S19`) |
| `attachment.digest` | the SHA-256 digest of a binary the application uploaded through storage `content-writer@1` |
| `attachment.media_type` | that binary's media type |
| `attachment.name` | its display name |

A 0.9.0 package holds no attachments.

Held by: `go/service/package_windows_test.go`, `go/service/package_test.go`,
`serve/logs_package_test.go` and `monitor/logging_package_test.go`.

## Outcomes

| outcome | meaning | rule |
| --- | --- | --- |
| `page` | a successful read; records present, or an at-end empty page | — |
| `gap` | the cursor no longer matches retained history; the caller restarts from an empty cursor | — |
| `unavailable` | the provider has no history, or history could not be read | — |
| `invalid_request` | the requested limit is outside 1..256 records or 1..65536 bytes | — |
| `record_too_large` | the first retained record alone exceeds the requested byte budget | — |
| `corrupt` | a retained record failed to decode | — |
| `unsupported` | the provider does not implement observation | — |
| `caller_unavailable`, `identity_required`, `wrong_user` | reply error codes for caller identity failures | — |
| `policy_unavailable`, `forbidden` | legacy reader@1/observer@1 reply errors for an unavailable decision or policy refusal | — |
| `invalid`, `not_permitted`, `forbidden`, `unavailable` | new application/native history typed results for invalid semantic bounds, OA policy denial, native or boundary denial, and uncertainty | LOG-P6, LOG-N1 |
| `os_authorization_required`, `os_authorization_pending` | typed protected-source results while the existing approval or helper page is pending; read again with the same cursor and bounds | LOG-N1 |
| `runtime_unavailable`, or the resolver's own refusal | the facade's resolution error: no runtime installed or reachable, or the runtime offers no logging sink | LOG-S11 |

## Bounds

| what | bound | rule |
| --- | --- | --- |
| queue depth (async handler) | 1024 records by default | LOG-S12 |
| write timeout | 5 s by default | LOG-S12 |
| retry backoff | 100 ms, doubling to 5 s, ±20% jitter | LOG-S12 |
| `HistoryReader.Read` / `HistoryObserver.Observe` page | 1..256 records | — |
| page byte budget | 1..65536 encoded-record bytes | — |
| `HistoryObserver.Observe` wait | 0..30000 ms | — |
| `ReadMemory` page | 1..256 records and 1..1048576 encoded-record bytes, within one IPC frame | LOG-P11 |
| `ReadMemory` wait | 0..30000 ms | LOG-P11 |
| debug package window | at most 7 days, `package_window_ms` | LOG-K1 |
| debug package chunk | at most 65536 bytes, `package_chunk_bytes` | LOG-K1 |
| debug packages | 2 in preparation and 4 kept per caller, 4 in preparation and 16 kept in all; 200,000 OA records or 256 MiB, and 10,000 rows per native source, each | LOG-K1 |
| debug package `Read` wait | 0..30000 ms | LOG-K1 |
| view page | 1..256 rows within one default IPC frame | LOG-V1 |
| view `Observe` wait | 0..30000 ms | LOG-V1 |
| view selection | 0..64 distinct programs of at most 1024 bytes, 0..8 distinct sources, text 1..256 bytes | LOG-V1 |
| view `Read` scan | 200,000 OA records examined per page, from 5 minutes before the boundary widening fourfold | LOG-V1 |
| debug package kept | one hour, `package_kept_ms` | LOG-K5 |
| Go sink/reader/observer default per-call wait | `ipc_default_call_budget_ms`, 5 s | — |
| history policy decision budget | 500 ms, past which the runtime answers `policy_unavailable` | — |

## Divergences

- **LOG-S14.** An older build can save an index after a repair whose day
  reflects the repair time. A valid index keeps its existing behavior.
  Ordinary application quota compaction can restart the file's age.
- **LOG-I5.** RFC 9440 §2.4 sanitises an unauthenticated `Client-Cert`
  field away; a receiver here keeps the incoming field, at its standing,
  because `LOG-I4` and the reader's need for the evidence outrank the
  tidiness.
- **LOG-I15.** DKIM (RFC 6376) and RFC 8785 canonical JSON are the
  ancestors, but the binding key is symmetric, HMAC-SHA256, not
  asymmetric: every platform furnishes it, and the assessor holding the
  key is the trust root of its own sink, so a verifier can forge what it
  verifies. This is not the mechanism for a reader that must not be
  trusted with that.

## Not built

- Crashes no in-process hook can report through the generated client: a Go
  panic on another goroutine or a fatal error in an adopting program, a
  Python fatal signal (`faulthandler`), a C++ or Rust native fault, a C++
  exception on another thread under MSVC, and a crash of the Asks
  presenter. Ruling 4 of decisions/RULINGS-2026-11-23-logging-adoption-crash.md
  routes each: native faults through the operating system's crash reports,
  Go and Python through a crash output handle the service holds, both in
  0.9.1, and the presenter through its supervisor in L2b.
- The runtime's own memory ring dies with the runtime; its crash record
  carries the stack and exit code, and its persisted records remain.
- The native logger of `LOG-S15` in C++, Rust and JavaScript (owner,
  2026-09-15). Held until 0.9.0. Go has `DefaultWithNative`, and Python has
  `resolved_handler(native=...)`.
- An owned retention mutation API for retained history; complete
  retention/replay subscriptions remain implementation work.
- Standalone macOS Unix-socket calls lack Program proof and fail closed.
  The installed runtime uses XPC for Program-protected IPC calls.

## Next

- User, machine and run controls for `LOG-S14`'s retention keys, with
  retention-key locking, provenance and stamp, wait on the accepted config
  `reader@2`/`editor@2`/`observer@2` dependency.

## What a conformance run can reach

One driver exists, in Go, at `go/cmd/replay`, and the scenarios in
`testdata/scenarios/` are green against it on Windows and on Linux. Every
rule above is therefore **proven against one implementation and UNPROVEN
against any second**, which for a module whose claim is that several
languages agree on one record format is the gap that matters: a green
against one implementation proves that it agrees with itself.

**Reachable by a driver alone**, needing nothing but the machine it runs
on: the shape of one encoded record, a reader refusing a schema, an
oversized record shrinking in the service's store, a record whose retained metadata alone will not
fit, a cap too small for any record at all, a message of three-byte
characters cut to fit without splitting one, the identity chain along a
real two-hop path, a contradiction that must survive, and three attacks on
the chain — a forged earlier hop, an unauthorised relay, evidence altered
after it was bound — plus a forged binding, none of which is promoted, and
a record that arrives with no chain.

**Declared and reached by no scenario**, each for a stated reason:

| rule | why no scenario reaches it |
| --- | --- |
| `LOG-I3` | a naming convention for mechanisms. A driver that named parties instead would still answer with tokens, and no expectation could tell which it meant |
| `LOG-S11` | the scenario vocabulary has no facade resolver to leave absent. Each language's facade tests reach it instead: Go `TestAdoptedSinkWithNoRuntimeFailsWithTheResolutionError`, `TestExplicitHandlerWithNoRuntimeIsTheResolutionError` and the facade client's `TestNoRuntimeInstalledIsAResolutionError`; Python `test_adopted_logging_with_no_runtime_fails_and_substitutes_nothing`; C++ `facade_resolution_error`; Rust `adopted_sink_with_no_runtime_is_the_resolution_error`; JavaScript `absence.mjs` |
| `LOG-S12`, `LOG-S13` | the scenario vocabulary scripts one write at a time and has no clock, outage or queue. The shared fault `conformance/faults/sink-outage` reaches both in every language's tests instead: Go `TestSinkOutageFixture` and `TestBoundHandlerDeliversRecordsLoggedWhileTheRuntimeRestarts`; Python `test_sink_outage.py` and `test_handler.py`; C++ ctest `logging_sink_outage`; Rust `sink_outage_fixture` and, through `log::info!`, `log-over-abstraction-logging` `sink_outage_through_log_macros`; JavaScript `test/logging.test.mjs` |

**Reached against a benched chain.** The scenarios hand the driver what a
platform's attester answered, so the arithmetic of the chain is judged on
any machine. The runtime's logging service binds callers through Program
proof on Windows, Linux and macOS (`LOG-P4`).

**Not reachable by any run, in any language but one.** Python, C++, Rust
and JavaScript have generated record codecs and logging clients, and
Python and C++ read the shared record fixtures in `testdata/records/`. No
second driver runs these scenarios.

**The shared runner's page.** The driver contract page carries this
module's section: its verdicts, the shape of its answers and the
operations the scenario files use.
