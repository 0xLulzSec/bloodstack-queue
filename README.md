# bloodstack-queue

A persistent job queue in **pure Blood Lang**: enqueue, lease with a
deadline and fencing token, ack, fail with exponential-backoff retry,
dead-lettering, delayed jobs and a worker loop. No FFI and no
dependencies — persistence is an append-only write-ahead log (WAL)
file written through the standard filesystem layer, flushed to stable
storage after every record by default.

It also carries byte-level wire codecs for two broker protocols —
**AMQP 0-9-1** and **Kafka** — plus blocking TCP clients built on them:
an AMQP client that handshakes, publishes and consumes, and a Kafka
client that tracks correlation ids and reads cluster metadata. See
[Clients](#clients-amqp-and-kafka) and
[Wire codecs](#wire-codecs-amqp-0-9-1-and-kafka) for exactly what they do
and do not cover.

Delivery is **at-least-once**: a job leased but never acked becomes
ready again after its lease deadline or on sole-owner recovery, so
handlers should tolerate seeing a job more than once and make their
effects idempotent where that matters.

## Install

No release tag exists yet for this package (local development version 0.4.0), so there is no pinned `blood pkg add github:…@vX.Y.Z` install to copy today. Clone the repository next to your project and vendor it as a path dependency in `package.blood`:

```blood
Dep { name: "bloodstack_queue", source: .Path { path: "../bloodstack-queue" }, caps: [] }
```

Path dependencies must be workspace members: put a `workspace.blood`
at the common ancestor of your project and the clone, declaring both
(a bare `../bloodstack-queue` path dependency without it is refused by the
toolchain):

```blood
Workspace {
    members: ["app", "bloodstack-queue"]
    toolchain: "0.0.28"
}
```

That is, `app/` (your project; replace `app` with its directory name)
sits next to `bloodstack-queue/` under that ancestor, and the `Dep` above goes in
`app/package.blood`. If your layout differs, adjust the member names
and the `Dep` path together so both still resolve to workspace members.

## Quick start

```blood
namespace app

pub fn main() needs { std.sys.Fs, std.sys.Stdio } fails { std.sys.IoError, std.Malformed } {
    // Backoff: 100ms base, doubling per attempt, capped at 1000ms.
    let q = bloodstack_queue.Queue.open_with("jobs.wal", 100, 1000)?
    let now: u64 = 10000

    let _ = q.enqueue("email", "welcome@example.com", 3, now)?
    let _ = q.enqueue_at("report", "weekly", 3, now + 60000)?   // delayed

    // The handler returns "" on success, or an error message to retry.
    let stats = q.work(now, 10, { job =>
        if job.kind == "email" { "" } else { "not ready" }
    })?
    std.sys.Stdio.write_out("succeeded=${stats.succeeded} failed=${stats.failed}\n")?
}
```

Time is explicit: every operation takes `now_ms` (milliseconds, any epoch
the caller chooses). Delayed jobs, lease deadlines, retry timing and
tests are therefore fully deterministic, with no clock dependency inside
the queue. Writers sharing one WAL must share one clock epoch, or lease
deadlines are meaningless across them.

Manual leasing looks like this — note the fencing token:

```blood
let leased = q.dequeue(now)?
if leased is .Some(job) {
    // ... do the work before job.lease_deadline_ms ...
    let settled = q.ack(job.id, job.lease_token, now + 5)?
    // settled is false if the deadline passed or another worker
    // re-leased the job under a newer token in the meantime.
}
```

## API

| Call | Meaning |
|---|---|
| `Queue.open(path)` | Open or create a queue at a WAL file; replays the log. Sole-owner restart path: unacked leases become ready again. Default backoff 1s → 60s cap, 30s leases, flush after every record. |
| `Queue.open_with(path, base_ms, max_ms)` | Same, with custom backoff base and cap. An empty path gives a volatile in-memory queue. |
| `Queue.open_shared(path)` | Open for sharing one WAL between writers: unacked leases stay leased under their token and deadline. |
| `Queue.open_exclusive(path) -> ExclusiveQueue` | Single-owner mode: hold the WAL file lock for the value's whole lifetime. `ExclusiveQueue.close(move owner)` releases it and returns the plain `Queue`. Same job operations as `Queue`. |
| `Queue.open_with_options(path, options)` / `Queue.open_exclusive_with_options(path, options)` | All knobs at once (`QueueOptions` from `queue_options()`: backoff, `durable`, `recover_leases`, `lease_timeout_ms`, `max_wal_bytes`, `max_idempotency_keys`). |
| `Queue.open_durable(path)` / `Queue.open_with_durable(path, base_ms, max_ms)` | Compatibility aliases: flushing every record is now the default everywhere. |
| `Queue.repair_quarantine(path) -> u64` | Operator repair after a corrupt replay: quarantine the invalid suffix, truncate the WAL to its valid prefix, return the quarantined byte count. |
| `q.reload()` | Refresh this instance's snapshot from the WAL, picking up other writers' changes. |
| `q.recover_expired_leases(now_ms) -> u64` | Release leases past their deadline back to ready; returns how many. Live leases are never touched. `q.recover_leases(now_ms)` is the previous name with the same expired-only meaning. |
| `q.enqueue(kind, payload, max_attempts, now_ms) -> u64` | Enqueue a job due now; returns its id. Empty kind, kind over `MAX_JOB_KIND_BYTES` (1024), payload over `MAX_JOB_PAYLOAD_BYTES` (1048576), `max_attempts` of 0 or over `MAX_JOB_ATTEMPTS` (1000) is rejected with `std.Malformed` and writes nothing. |
| `q.enqueue_at(kind, payload, max_attempts, run_at_ms) -> u64` | Enqueue a job due at a future time (delayed job). `run_at_ms` at `u64::MAX` is rejected: such a job could never be settled. |
| `q.enqueue_idempotent(kind, payload, max_attempts, now_ms, key) -> u64` / `q.enqueue_at_idempotent(..., run_at_ms, key)` | Enqueue with an idempotency key (max `MAX_IDEMPOTENCY_KEY_BYTES`, 512). A retry with the same key and same kind/payload/max_attempts returns the original id and writes nothing — even after completion, reopen, or compaction. Reusing the key for a different job, or an empty/oversized key, is `std.Malformed`. The first write's schedule stands. |
| `q.idempotent_job_id(key) -> Option<u64>` | The job a retained idempotency key created, as of the last operation or `reload()`. |
| `q.forget_idempotency_key(key) -> bool` | Drop a retained key so it can be reused. Only a terminal job's key can be forgotten (done, dead-lettered, or dropped by compaction); a ready/leased job's key or an unknown key is false. Forgetting clears the key from the old job, so reusing it and later requeueing a dead job cannot put two live jobs under one key. Keys are retained until forgotten — forget them once producer retries are impossible. |
| `q.dequeue(now_ms) -> Option<Job>` | Lease the longest-due job (earliest due time, then non-retries before retries, then lowest id; expired leases count as due again); counts as one attempt and stamps `lease_token` + `lease_deadline_ms`. |
| `q.dequeue_with_lease(now_ms, lease_timeout_ms) -> Option<Job>` | Same with a per-lease timeout; 0 uses the queue default. Over `MAX_LEASE_TIMEOUT_MS` (24h) is `std.Malformed`. |
| `q.ack(id, lease_token, now_ms) -> bool` | Mark a job done. True only for the current token before its deadline; stale, expired, unknown and wrong-state acks are rejected and write no record. |
| `q.fail(id, lease_token, now_ms, error) -> Outcome` | `.Retrying` after backoff, `.DeadLettered` once attempts reach `max_attempts`, `.StaleLease` for a stale token or passed deadline, `.IllegalTransition` when the job is not leased, `.Unknown` for an unknown id. Rejections write no record. |
| `q.extend_lease(id, lease_token, now_ms, extend_ms) -> bool` | Move the current lease's deadline to `now_ms + extend_ms`, only forward, only for the current holder; `extend_ms` over `MAX_LEASE_TIMEOUT_MS` (24h) is false. |
| `q.heartbeat(id, lease_token, now_ms) -> bool` | Extend the current lease by the queue's configured `lease_timeout_ms` from `now_ms`. False once the deadline has passed or the token is stale. |
| `q.nack(id, lease_token, now_ms, error) -> Outcome` | Negative acknowledgement: exactly `fail` — retry after backoff, or dead-letter at `max_attempts`. |
| `q.requeue_dead(id, now_ms) -> bool` | Return a dead-lettered job to ready with attempts reset and `last_error` preserved. False for any other state. |
| `q.purge_dead(id) -> bool` / `q.purge_all_dead() -> u64` | Permanently remove dead-lettered job(s), each removal its own durable record. False/0 when nothing is dead; other states are never purged. A retained idempotency key stays as a tombstone until forgotten. |
| `q.work(now_ms, max_jobs, handler) -> Stats` | Worker loop: drain due jobs through `handler: (Job) -> str`, settling each under its fencing token. |
| `q.dead_letters() -> Vec<Job>` | Jobs that exhausted their attempts, with `last_error` recorded. |
| `q.pending_count()` / `q.due_count(now_ms)` / `q.leased_count()` | Queue depth inspection, as of the last operation or `reload()`. |
| `q.quarantined_bytes() -> u64` | Bytes copied to `<path>.quarantine` by the most recent replay that found a torn or corrupt suffix; 0 when the log replayed clean. |
| `q.recovery_report() -> RecoveryReport` | Most recent replay: records applied, valid prefix bytes, quarantined bytes, tail (`Clean`/`TornTail`/`Corrupt`), first bad offset, leases recovered at open. |
| `q.compact()` | Atomically replace the WAL with a snapshot of live jobs plus the id and token counters. |
| `backoff_ms(base, max, attempt) -> u64` | The retry delay for a 1-based attempt: base, 2×base, 4×base, … capped. |
| `quarantine_path(path) -> str` | Where torn/corrupt WAL suffixes are preserved: `<path>.quarantine`. |

A `Job` carries `id`, `kind`, `payload`, `attempts`, `max_attempts`,
`run_at_ms`, `last_error`, `lease_token`, `lease_deadline_ms` and
`idempotency_key` (`""` when none), plus
`job.state_name()` (`"ready"`, `"leased"`, `"done"` or `"dead"`).
Payloads are plain strings — encode structured data however the
application prefers. Tabs, newlines, percent signs and unicode in
`kind`/`payload` round-trip through the log unchanged, and control
bytes (ESC, NUL, …) in a payload are percent-escaped in the WAL, so
a job can never inject a record or spoof a terminal inspecting the
log. Kinds and idempotency keys are identifiers, compared
byte-exactly with no Unicode normalization: a new kind or key
carrying combining marks (a decomposed/NFD spelling), zero-width or
bidirectional controls, or terminal control bytes is rejected with
`std.Malformed` — send the composed (NFC), printable spelling, so a
producer retry can never silently become a second job under a
look-alike key. Older WALs carrying such kinds/keys still replay,
and a retry of a legacy key still deduplicates.

## Leases, deadlines and fencing

Every lease gets a deadline (`now_ms + lease_timeout_ms`, 30s by
default) and a fencing token from a strictly increasing counter that
is never reused, including across restarts and compaction. The lease
is valid while `now_ms < lease_deadline_ms`. `ack`, `fail` and
`extend_lease` must present the current token before the deadline:

- Once the deadline passes, the holder can no longer settle the job,
  even if nobody else has taken it yet.
- The job then becomes leasable again; the next `dequeue` hands it out
  under a larger token (or dead-letters it if its attempt budget is
  already exhausted), and the stale holder's token is rejected from
  then on — a slow or crashed worker cannot ack or fail a job another
  worker now owns.
- `q.recover_expired_leases(now_ms)` makes expiry explicit in the log
  and the counts; dequeue also re-leases expired jobs on its own.
- A worker that needs longer than one timeout heartbeats before the
  deadline: `q.heartbeat(id, token, now_ms)` pushes the deadline out
  by the configured timeout, `q.extend_lease(...)` by a chosen amount.
  A heartbeat at or after the deadline is refused — the lease is
  already lost, whether or not another worker has taken the job.
  Settling is `ack` on success and `nack`/`fail` on failure; both
  require the current token before the deadline.

The token is a fencing token, not a credential: anyone who can read
the WAL can read current tokens, and tokens are issued sequentially,
so they are predictable by design. It protects against stale
workers, not against writers with file access or callers who can
guess the next token. Never expose `ack`/`fail`/`extend_lease` (or
`requeue_dead`/`purge_dead`) to untrusted callers without an
authorization wrapper that binds each job to its owner — the token
alone is not that check.

Delivery attempts are capped by `max_attempts` on every path — fail,
lease expiry, and crash recovery alike — so a poison job that always
fails or always kills its worker dead-letters after exactly
`max_attempts` deliveries and is never delivered again until
`requeue_dead`. `ack`/`fail`/`nack`/`heartbeat` on a ready or dead
job are rejected and write no record; `fail` from ready cannot
schedule retries or burn attempts. Stored `last_error` is capped at
`MAX_JOB_ERROR_BYTES` (4096) with a truncation marker, and an empty
fail error is stored as `(no error message)`. `work()` processes
each job at most once per call, even with zero backoff, so one call
cannot burn a job's whole attempt budget. Due jobs are leased
longest-due first (earliest `run_at_ms`, or passed deadline for an
expired lease), then non-retries before retries, then lowest id:
a zero-backoff poison retry cannot starve a waiting
never-delivered job, and a retry's fixed due time means a stream
of new jobs cannot starve the retry either. `max_attempts` is
capped at `MAX_JOB_ATTEMPTS` (1000) on enqueue and replay, and
lease durations at `MAX_LEASE_TIMEOUT_MS` (24h), so neither a
poison job nor a dead holder can wedge the queue indefinitely;
long work heartbeats. A backward clock jump cannot make a retry
instantly due: `fail` schedules from the latest time the instance
has seen, never from a rewound reading.

Producer retries are safe with `enqueue_idempotent`: if a producer
crashes after the record is durable but before seeing the returned
id, retrying with the same key returns that id instead of creating
a duplicate. Keys survive restart and compaction as tombstones and
are retained until `forget_idempotency_key` drops a terminal
job's key (done, dead-lettered, or compacted away), so unbounded
key minting needs a forget policy; as a backstop, retained keys are
capped by `max_idempotency_keys` in options (default 100000, 0 selects
the default): a new distinct key past the cap is `std.Malformed`, while
retries of retained keys still deduplicate and forgetting frees slots. Forgetting is the end of the
dedup window: a producer retry after the forget creates a new
job, so forget only once retries are impossible. Delivery to handlers
remains at-least-once; idempotency keys deduplicate enqueue, not
handler effects. Likewise there is no requeue budget:
`requeue_dead` resets the attempt count every time, so an operator
or API that requeues in a loop can cycle a poison job forever —
bound requeues in the caller. The WAL size cap still bounds log
growth between compactions, and compaction drops the cycle history.

State transitions are validated twice: live operations check the
job's current state, token and deadline before writing anything, and
replay checks every record against the state built so far (enqueue
creates a ready job with the next sequential id; lease requires
ready or a superseded lease with the next sequential token;
ack/fail/recovery/extension require the matching token on a leased
job; requeue requires dead; counter headers appear only as the
first record, and snapshot/tombstone records only inside a declared
snapshot or a legacy snapshot prefix). Id or token gaps, leading-zero
numbers, and snapshot records injected after operational records are
corruption, not a smaller or reordered queue.
An illegal live transition is rejected with no record written; an
illegal record in the WAL is corruption (below).

## How persistence works

Every state change appends one record to the WAL **before** the
in-memory state changes, so a failed write leaves the queue untouched:

```text
E  <id>  <kind>  <payload>  <max_attempts>  <run_at_ms>  [<key>]  enqueue
L  <id>  <token>  <deadline_ms>                             lease
A  <id>  <token>                                            ack
F  <id>  <token>  <run_at_ms>  <error>                      fail, retry
D  <id>  <token>  <error>                                   dead-letter
V  <id>  <token>  <run_at_ms>                               expired-lease recovery
X  <id>  <token>  <deadline_ms>                             lease extension
R  <id>  <run_at_ms>                                        requeue from dead
N  <next_id>  <next_token>  <snapshot_records>  /  S  <snapshot>  compaction
K  <id>  <key>  <kind>  <payload>  <max_attempts>           idempotency tombstone
G  <key>                                                    forget tombstone
P  <id>                                                     purge dead job
T  <s_count>  <k_count>  <next_id>  <next_token>  <crc>      snapshot trailer
```

Fields are tab-separated with `%`-escaping, numeric fields are parsed
strictly, and each record ends with a checksum tag (`#c<value>`).
The value is hash-chained: it covers the previous record's checksum
and this record's body under a fixed magic domain string
(`bloodstack-queue/wal/v1`), so deleting, reordering, editing or
splicing records breaks the next link and fails replay as
corruption — including deletions the sequential id/token checks
alone would miss, such as a dropped lease-extension record. The
record shape is unchanged, so pre-chain logs (plain CRC-32C, or the
legacy checksum of older versions) replay as the chain's prefix and
migrate by chaining onto their last checksum, with no rewrite; a
reader that predates the chain fails closed on the first chained
record instead of misreading it. The chain is a CRC, not a MAC: it
detects damage and non-recomputing edits, not a writer who
recomputes the whole chain. Job ids and fencing tokens are never
reused, including across restarts and compaction.

Format generations only move forward within a log: pre-0.4
tokenless shapes (legacy checksum), 0.4 token shapes (legacy
checksum), plain CRC-32C, then chained CRC. Replay accepts an older
generation only before any newer one — a legacy tokenless ack
appended after a modern lease is corruption, never a fencing
bypass, and a plain-CRC record after chained records is corruption.
A legacy lease receives a fresh token and no deadline. New writes
always use the shapes above, chained.

Each append writes **only the new record** in append mode, never the
whole log, and flushes it to stable storage before the operation
returns (unless `durable` was explicitly turned off in options). The
only whole-file writes are compaction and quarantine copies, both
atomic replacements under the lock, so a crash during either leaves
the old file or the new one, never a mixture. The lock is the
filesystem layer's sidecar lock file, never renamed, so a compaction
rename cannot split writers onto two inodes. Call `compact()`
periodically on long-lived queues to drop acked jobs and superseded
records; it preserves outstanding lease tokens, deadlines and
idempotency keys (done jobs' keys become `K` tombstones). A snapshot
declares its record count in the header and closes with a `T`
trailer carrying a CRC-32C over every snapshot record body: a
snapshot truncated or edited at any point — including torn
mid-record or in its trailer — is corruption at replay, never a
silently smaller queue: the whole snapshot is quarantined from its
header, so one `repair_quarantine` leaves a WAL that opens. The WAL is capped at
`max_wal_bytes` (default `MAX_WAL_BYTES`, 1 GiB; 0 disables): open,
refresh and appends fail fast with `std.Malformed` rather than
reading or growing without bound — compact or raise the cap.
Compaction itself is never refused for size (it is the cap remedy);
a snapshot of a mostly-live set can exceed the cap, and reopening
under that cap then fails fast until the cap is raised.

### Replay: torn tails and corruption are explicit

Opening a queue replays the log in order and validates every record.
Two kinds of damage are handled differently, and neither is silent:

- **Torn final record** — bytes with no terminating newline at end of
  file, the signature of a crash mid-append. The torn bytes are copied
  to `<path>.quarantine`, truncated from the WAL (flushed), and the
  queue opens on the valid prefix with `q.quarantined_bytes()`
  reporting how much was set aside.
- **Corrupt record** — a complete record that fails its checksum, is
  not valid UTF-8, has an out-of-range or oversized field, or
  describes an illegal state transition. Opening fails with
  `std.Malformed` at the record's byte offset, the invalid suffix is
  copied to `<path>.quarantine`, and the WAL itself is left untouched.
  Inspect the quarantine file, then call
  `Queue.repair_quarantine(path)` to truncate the WAL to its valid
  prefix and open again. Jobs described only by quarantined records
  are not recovered automatically.

The same rules apply when a refresh during an operation finds damage
left by another writer: the suffix is quarantined and the operation
fails with `std.Malformed` instead of absorbing it. A torn tail is
also truncated, so retrying the operation proceeds; a corrupt suffix
keeps failing until `repair_quarantine` runs. Each quarantine write
replaces the previous `<path>.quarantine`; it is an inspection aid,
not an archive.

The CRC detects torn and corrupted records; it is not a MAC and
does not stop deliberate tampering by someone who can write the WAL.

### Writers: serialized operations, optional single owner

Several `Queue` instances — in one process or many — may share one WAL
file. Open them with `Queue.open_shared(path)`. Every mutating
operation takes an exclusive advisory file lock on the WAL
(`std.sys.Fs.lock_path`, blocking on a real filesystem) and holds it
for the whole refresh-validate-append-flush sequence, so exactly one
writer appends at a time: ids and tokens are never duplicated, records
are never lost or interleaved, and a live lease is not handed out
twice. Under the lock the instance first refreshes from the log if
another writer changed it — appended records are applied
incrementally, a rewritten log (compaction, repair) is replayed in
full. The per-operation lock is never held while a `work()` handler
runs. Inspection counts are a snapshot as of the last operation or
`reload()`.

For a strict single writer, `Queue.open_exclusive(path)` returns an
`ExclusiveQueue` that holds the file lock for its whole lifetime: no
other library writer can open or mutate the WAL until
`ExclusiveQueue.close(move owner)` releases it and returns the plain
queue. The lock makes the value linear, so consume it on every exit
path — `defer { let _plain = ExclusiveQueue.close(move owner) }` is
the usual pattern. On a real filesystem a contending writer blocks;
there is no fail-fast try-lock, so a stuck owner means stuck writers
until it closes or its process exits.

Lease recovery at open is split by ownership:

- `Queue.open` / `open_with` / `open_exclusive` are the sole-owner
  restart path: unacked leases become ready again at open and their
  old tokens stop working. Recovery is persisted — one `V` record
  per recovered lease is appended under the open lock before open
  returns — so shared writers see the job ready, the stale holder
  cannot settle it through any instance, and a later refresh cannot
  resurrect the lease. Do not use the first two while other
  writers may hold live leases — a starting instance would void them
  (the exclusive lock prevents that overlap for `open_exclusive`).
- `Queue.open_shared` leaves leases leased. Expiry is then driven by
  deadlines: dequeue re-leases past-deadline jobs, and
  `recover_expired_leases(now_ms)` releases them explicitly. Attempts
  and `last_error` are preserved either way, so a repeatedly crashing
  job still dead-letters.

The lock is advisory: it coordinates writers that use this library, on
a filesystem with working `flock`-style locking. A writer that edits
the WAL by hand, or a network filesystem with broken locking, is
outside the guarantee.

### Durability and its limits

By default every record is flushed to stable storage before its
operation returns, at the cost of one flush per operation. Setting
`durable: false` in options leaves flushing to the operating system:
process-crash safe, but a power loss can drop recent records. If a
write or flush fails part-way, the operation reports an error, the
in-memory state is unchanged, and the instance is **poisoned**
(`q.is_poisoned()`): every further operation fails with
`std.Malformed` until the queue is reopened, because the tail may be
partial, complete-but-unsynced, or absent and appending past it
could turn a torn tail into mid-log corruption. Reopening replays or
quarantines the tail honestly; a complete record that did reach the
file is applied then, even though the original operation reported
an error — one more reason handlers must tolerate at-least-once
delivery, and producers should use idempotency keys.

Honest limits of the current design:

- One WAL file on one filesystem: no replication, no failover, and
  replay/refresh cost grows with log size between compactions.
- Flushing covers the WAL file's contents, and the append that
  creates the WAL also flushes the parent directory so the WAL and
  lock-sidecar entries reach stable storage. Compaction/quarantine
  replacements flush their directory via the atomic-write path.
- Deadlines trust the caller's `now_ms`. Clock skew between writers,
  or a caller passing the wrong epoch, can expire leases early or
  late; fencing still prevents a stale holder from settling a
  re-leased job.
- A lease record superseding a previous lease is accepted on replay
  when its token is fresh, because the record alone cannot prove the
  old deadline had passed; live writers only supersede after expiry
  or sole-owner recovery, and the old token is fenced out either way.
  For the same reason replay cannot bound a lease record's deadline
  to the 24h live cap (the record carries no lease-start time, and a
  job may legitimately be dequeued long after it was due): a writer
  who can append a recomputed-chain record can wedge a job under a
  far-future deadline. WAL writers are trusted; the chain detects
  damage and non-recomputing edits, it is not a MAC.
- Handlers run in-process and synchronously in `work()`; there is no
  preemption of a handler that runs past its lease deadline. Drive
  `dequeue`/`ack` directly with advancing times for long jobs, and
  use `extend_lease` to keep a lease alive.

## Example

```bash
cd examples && blood run
```

Enqueues an email job, a flaky resize job and a delayed report, drains
the due jobs, retries the flaky one after its backoff, then reopens the
queue from its WAL file and compacts it:

```text
processed=2 succeeded=1 failed=1 dead=0
retry processed=1 succeeded=1
after reopen: pending=1 due=0 leased=0 dead=0
after compact: pending=1
```

## Wire codecs: AMQP 0-9-1 and Kafka

Both codecs are fail-closed: truncated input, a declared length above a
caller-supplied cap, an unknown frame or field type, invalid UTF-8 in a
string field, reserved bits set, or trailing bytes after a structure all
fail with `std.Malformed` instead of yielding a partial value. Encoders
validate ranges (a `shortstr` over 255 bytes, a basic method on channel 0,
a `frame-max` under the 4096 minimum) before writing anything. Decoders
report how many bytes they consumed, so a caller buffering a stream can
keep the remainder for the next frame. The frame decoders also have
`*_classified` variants (`amqp_decode_frame_classified`,
`kafka_decode_request_frame_classified`,
`kafka_decode_response_frame_classified`) returning
`Result<_, DecodeError>`: `DecodeErrorKind.Truncated` means the bytes
are a valid prefix — buffer more and retry — while `.Corrupt` (bad
frame type, over-cap declaration, bad end octet, invalid contents of
a complete frame) means no suffix can fix it and the stream should be
abandoned. The codecs themselves open no
socket; the clients below own the transport, sequencing and correlation
ids on top of them.

### AMQP 0-9-1

| Call | Meaning |
|---|---|
| `amqp_protocol_header()` | The 8 opening bytes `AMQP 0 0 9 1`. |
| `amqp_encode_frame(type, channel, payload)` / `amqp_decode_frame(data, max_payload)` | One frame: type octet, channel, payload size, payload, `0xCE` end octet. Types 1 method, 2 content header, 3 content body, 8 heartbeat. |
| `amqp_encode_heartbeat()` | The 8-byte heartbeat frame (channel 0, empty). |
| `amqp_encode_method_frame(channel, class, method, args)` / `amqp_decode_method(frame)` | Method frame envelope (class-id, method-id, arguments). |
| `amqp_encode/decode_connection_start`, `_start_ok`, `_tune`, `_tune_ok`, `_open`, `_open_ok`, `_close`, `_close_ok` | Connection handshake structures, including server/client property tables and the PLAIN response helper `amqp_plain_response(user, password)`. |
| `amqp_negotiate_limit(client, server)` / `amqp_negotiate_heartbeat(client, server)` | Tune negotiation: lower of the two proposals, with the protocol's zero rules. |
| `amqp_encode/decode_channel_open`, `_open_ok`, `_close`, `_close_ok` | Channel lifecycle structures. |
| `amqp_encode/decode_basic_qos`, `_consume`, `_consume_ok`, `_cancel`, `_cancel_ok`, `_publish`, `_return`, `_deliver`, `_ack`, `_nack`, `_reject` | Basic-class structures, with bit fields packed lowest-first as on the wire. |
| `amqp_encode_content_header` / `amqp_decode_content_header` | Content header frame with `AmqpBasicProperties` (content type/encoding, headers table, delivery mode, priority, correlation/reply-to/expiration/message ids, timestamp, type, user/app ids); absent properties are `None`. |
| `amqp_encode_publish_message(channel, publish, properties, body, max_body_payload)` | A whole published message: publish method, content header, then body frames chunked to the given payload cap. |
| `amqp_encode_table(fields)` | Field-table encoding; decoding happens inside the structures that carry tables. |

Field tables support long string (including non-UTF-8 binary values,
carried in `bytes`), signed 8/16/32/64-bit and RabbitMQ unsigned
8/16/32-bit integers, boolean, timestamp, decimal, nested table,
array, byte array and void values (`AmqpField`, with
`amqp_field_str/i32/i64/bool` constructors). Float and double values
round-trip as their IEEE-754 bit patterns in `bytes`. Unknown type
octets are rejected rather than skipped, since an unrecognised type
has no trustworthy length; table/array nesting depth (16) and
entries per container (`AMQP_MAX_TABLE_ENTRIES`) are capped. Exchange and queue
declaration, transactions and publisher confirms are not covered; the
generic method-frame envelope can carry them if a caller encodes the
arguments itself.

### Kafka

| Call | Meaning |
|---|---|
| `kafka_encode_request_frame(header, body)` / `kafka_decode_request_frame(data, flexible, max_size)` | Size-prefixed request framing. Header: api key, api version, correlation id, nullable client id, plus tagged fields for flexible api versions (request header v2 vs v1). |
| `kafka_encode_response_frame(correlation, flexible, body)` / `kafka_decode_response_frame(data, flexible, max_size)` | Response framing (header v0/v1). Responses carry no api key or version; the caller matches by correlation id and decodes the body as the request it sent. |
| `kafka_encode_varint` / `kafka_decode_varint` | Zig-zag varints over the full i64 range; overlong non-canonical encodings are rejected. |
| `kafka_encode_metadata_request_v9(correlation, client_id, req)` / `kafka_decode_metadata_request_v9(data, max_size)` | Metadata API (key 3) version 9 request: compact topic array (null = all topics), auto-create and authorized-operations flags. |
| `kafka_encode_metadata_response_v9(correlation, resp)` / `kafka_decode_metadata_response_v9(data, max_size)` | Metadata v9 response: brokers (host, port, rack), cluster id, controller, topics with partitions (leader, leader epoch, replicas, ISR, offline replicas) and authorized-operations fields. Body-only encode/decode pairs exist for both directions. |

Metadata version 9 is the first flexible version of that API, so it uses
compact strings/arrays and tagged fields throughout; unknown tagged
fields are skipped on decode after bounds and ordering checks, as the
protocol intends. Other APIs (produce, fetch, group membership, record
batches) and other Metadata versions are not covered, and there is no
ApiVersions negotiation: the caller states whether an api version is
flexible and picks versions both sides support.

## Clients: AMQP and Kafka

Blocking TCP clients built on the codecs. One client is one connection
used from one task at a time; methods return `Result<_, str>` and need
`std.sys.Net`, `std.sys.Dns` and `std.sys.Clock` (for read deadlines). Errors are plain strings — a broker
close carries its reply code and text, and a Kafka correlation-id
mismatch means the stream is desynchronised and the client should be
closed rather than reused. Every frame read/write is bounded by
`read_timeout_ms` (default 120s, 0 selects the default, over 1h refused
at connect): a silent or trickling peer fails with a timeout instead of
hanging, and a heartbeat/frame flood while awaiting a method, content
or close-ok is refused after 10000 idle frames. There is no TLS. Frame
and response sizes are capped before buffering.

### AMQP client

Inside a function returning `Result<_, str>`, `?` propagates client
errors directly:

```blood
let config = bloodstack_queue.amqp_config("127.0.0.1")  // guest/guest, vhost "/"
let client = bloodstack_queue.amqp_connect(config)?     // Result<AmqpClient, str>
let _ = client.open_channel(1)?
let _ = client.publish_text(1, "jobs", "email", "welcome@example.com")?
let tag = client.consume(1, "jobs", "", false)?
let delivery = client.next_delivery()?
let _ = client.ack(1, delivery.delivery_tag)?
let _ = client.close()?
```

`amqp_connect` runs the full handshake: protocol header,
connection.start/start-ok with PLAIN authentication (refused up front if
the broker does not offer PLAIN), tune negotiation (the negotiated
`channel_max` / `frame_max` / `heartbeat_seconds` are readable on the
client), and connection.open for the configured virtual host.
Broker-initiated connection or channel close, at handshake or later, is
answered with close-ok and reported with its reply code and text.

| Call | Meaning |
|---|---|
| `amqp_config(host)` | Defaults: port 5672, guest/guest, vhost `/`, channel-max 2047, frame-max 131072, heartbeat 60s, 10s connect timeout, 120s read timeout. Edit fields before connecting. |
| `amqp_connect(config) -> Result<AmqpClient, str>` | Dial and handshake. |
| `client.open_channel(n)` / `client.close_channel(n)` | Channel lifecycle; `n` is checked against the negotiated channel-max. |
| `client.qos(channel, prefetch_count)` | basic.qos. |
| `client.publish(channel, exchange, routing_key, properties, body)` / `client.publish_text(...)` | Publish, body chunked to the negotiated frame-max. No publisher-confirm wait: success means the frames were written. |
| `client.consume(channel, queue, consumer_tag, no_ack) -> Result<str, str>` | Start consuming; returns the confirmed consumer tag. |
| `client.next_delivery() -> Result<AmqpDelivery, str>` | Wait for a delivery (heartbeats skipped; a basic.return is consumed and reported as an error). Deliveries that interleave while another call awaits its method-ok are stashed in arrival order and returned here first. |
| `client.ack/nack/reject(channel, delivery_tag, ...)` | Settle a delivery. |
| `client.cancel(channel, consumer_tag)` | Stop consuming. |
| `client.heartbeat()` | Send a heartbeat frame. Sending them on schedule is the caller's job. |
| `client.close()` | connection.close, wait for close-ok (draining in-flight frames), close the socket. |

Not covered: TLS, SASL beyond PLAIN, exchange/queue declaration,
transactions, publisher confirms, and automatic heartbeat scheduling or
reconnection. Declare topology with the generic method-frame codec or
broker tooling until declaration lands.

### Kafka client

```blood
let config = bloodstack_queue.kafka_config("127.0.0.1")
let client = bloodstack_queue.kafka_connect(config)?    // Result<KafkaClient, str>
let metadata = client.metadata(.Some(["jobs"]))?
client.close()
```

Kafka has no connection handshake, so `kafka_connect` only opens the
socket; `metadata` is the first real exchange. There is no ApiVersions
negotiation, SASL or TLS yet: the broker must accept Metadata v9, and
`request` callers pick api versions both sides support.

| Call | Meaning |
|---|---|
| `kafka_config(host)` | Defaults: port 9092, client id `bloodstack-queue`, 16 MiB response cap, 10s connect timeout, 120s read timeout. |
| `kafka_connect(config) -> Result<KafkaClient, str>` | Dial one broker. |
| `client.metadata(topics) -> Result<KafkaMetadataResponse, str>` | Metadata v9; `None` asks for every topic. |
| `client.request(api_key, api_version, flexible, body) -> Result<Vec<u8>, str>` | One round trip with correlation-id assignment and verification; returns the response body to decode as that api's response. |
| `client.close()` | Close the socket. |

Not covered: ApiVersions negotiation, SASL, TLS, produce/fetch, consumer
groups, record batches, broker failover and retries.


## Development

```bash
blood check
blood test    # including deterministic AMQP/Kafka codec
              # fuzz and frame/job budget caps (fuzz_tests.blood)
cd examples && blood run     # example worker
```

The queue tests cover FIFO leasing, delayed jobs, ack/fail semantics
under fencing tokens, backoff timing and capping, dead-lettering and
requeue, reopen persistence, crash recovery of an unacked lease with
the old token fenced out, stale-worker rejection after lease expiry
and redelivery, lease extension, heartbeat and nack semantics,
expired-lease recovery and
dead-lettering, illegal live transitions writing no record, illegal
transition records failing replay, torn tails (including a split UTF-8
character) quarantined and truncated with the count reported, corrupt
records failing open explicitly with quarantine plus operator repair,
payload escaping, job size caps, idempotent enqueue (retry dedup
across writers/reopen, key conflicts, tombstones surviving
done+compaction until forgotten, duplicate-key records as
corruption), ack/fail rejection from ready and dead states, poison
jobs dead-lettering after exactly max_attempts by fail and by lease
expiry, truncated snapshots rejected, purge, zero-backoff work
processing each job once per call, error capping, recovery reports,
WAL size cap and config validation, the worker loop, compaction
preserving lease token/deadline/counters, pre-0.4 log replay, and
durability on by default. Multi-writer tests interleave two instances
on one WAL — unique ids and tokens, no lost records, no double lease,
shared-open lease protection, compaction racing another writer's
enqueue, append-only growth, proof that operations take the file lock,
and the exclusive single-owner lock blocking a second writer until
close. Client tests run scripted fake brokers in forked tasks over
loopback TCP: the AMQP handshake with tune negotiation, a publish body
chunked to a small negotiated frame-max, consume/deliver/ack, heartbeat
skipping, a broker-refused handshake, Kafka metadata round trips with
correlation tracking, and a correlation-id mismatch. The codec tests
check encode and decode against byte fixtures computed from the
protocol layouts independently of this implementation (handshake,
publish, consume, deliver, content header, field tables, Metadata v9
request and response, varints), plus fail-closed cases: bad frame-end,
unknown types, oversized or truncated frames, truncated-vs-corrupt
classification, trailing bytes, reserved
flag bits, out-of-order tagged fields and invalid UTF-8. Deterministic
fuzz tests mutate fixed seed frames through the decoders and check
declared-length caps refuse oversized frames before allocation.

Requires Blood 0.0.28+. Blood is pre-alpha; APIs may change with the language.

## License

MIT. See [LICENSE](LICENSE).
