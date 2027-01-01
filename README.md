# bloodstack-queue

A persistent job queue in **pure Blood Lang**: enqueue, lease with a
deadline and fencing token, ack, fail with exponential-backoff retry,
dead-lettering, delayed jobs and a worker loop. No FFI and no
dependencies — persistence is an append-only write-ahead log (WAL)
file written through the standard filesystem layer, flushed to stable
storage after every record by default.

It also carries supported blocking clients and byte-level wire
codecs for two broker protocols — **AMQP 0-9-1** and **Kafka** —
with SASL authentication and TLS 1.3 transport, all in pure Blood
(no FFI, no dependencies). The supported scope and its honest
residual limits are stated in the codec and client sections below;
there is no WAL-to-broker bridge in this package. The clients are
exercised against scripted fake brokers over loopback TCP and
against an independent Python/OpenSSL TLS 1.3 broker (see
Development); they have not been run against a production RabbitMQ
or Kafka cluster, and nothing here is audited.

Delivery is **at-least-once**: a job leased but never acked becomes
ready again after its lease deadline or on sole-owner recovery, so
handlers should tolerate seeing a job more than once and make their
effects idempotent where that matters.

## Install

No release tag exists yet for this package (local development
version 0.5.0), so there is no pinned install to copy today.
Clone the repository next to your project and vendor it as a
path dependency in `package.blood`, recording the commit SHA
you vendored:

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
| `Queue.open_with_options(path, options)` / `Queue.open_exclusive_with_options(path, options)` | All knobs at once (`QueueOptions` from `queue_options()`: backoff, `durable`, `recover_leases`, `lease_timeout_ms`). |
| `Queue.open_durable(path)` / `Queue.open_with_durable(path, base_ms, max_ms)` | Compatibility aliases: flushing every record is now the default everywhere. |
| `Queue.repair_quarantine(path) -> u64` | Operator repair after a corrupt replay: quarantine the invalid suffix, atomically replace the WAL with its valid prefix plus `B` counter-advance records (dropped ids/tokens are never reissued), return the quarantined byte count. A suffix claiming counters more than `MAX_COUNTER_ADVANCE_STEPS` ahead fails with `std.Malformed`, WAL untouched. |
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
| `quarantine_path(path) -> str` | Where torn/corrupt WAL suffixes are preserved: `<path>.quarantine` (a previous, different copy is archived to `<path>.quarantine.<n>`, never overwritten). |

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
cannot burn a job's whole attempt budget, and a due job whose
budget was already exhausted before redelivery is counted in
`Stats.dead_lettered` even though no handler ran for it. Due jobs are leased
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
a duplicate; the retry writes nothing, so its own schedule field
is not validated against the first write's (which stands). Keys survive restart and compaction as tombstones and
are retained until `forget_idempotency_key` drops a terminal
job's key (done, dead-lettered, or compacted away), so unbounded
key minting needs a forget policy. Forgetting is the end of the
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
snapshot or a legacy snapshot prefix; inside a snapshot, one job
id carries at most one idempotency entry across its `S`/`K`
records and no two leases share a fencing token). Id or token gaps, leading-zero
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
B  <id_step>  <token_step>                                   counter advance (recovery/repair)
```

Fields are tab-separated with `%`-escaping, numeric fields are parsed
strictly, and each record ends with a checksum tag (`#c<value>`).
The value is hash-chained: it covers the previous record's checksum
and this record's body under a fixed magic domain string
(`bloodstack-queue/wal/v1`), so deleting, reordering, editing or
splicing records breaks the next link — including deletions the
sequential id/token checks alone would miss, such as a dropped
lease-extension record. A broken link with a record-shaped
successor after it is corruption; a broken link in the final
record, with nothing shaped after it, is classified as a torn
tail instead (see Replay below), quarantined and reported rather
than silently absorbed. The
record shape is unchanged, so pre-chain logs (plain CRC-32C, or the
legacy checksum of older versions) replay as the chain's prefix and
migrate by chaining onto their last checksum, with no rewrite; a
reader that predates the chain fails closed on the first chained
record instead of misreading it. The chain is a CRC, not a MAC: it
detects damage and non-recomputing edits, not a writer who
recomputes the whole chain. Job ids and fencing tokens are never
reused, including across restarts, compaction, torn-tail recovery
and operator repair: dropping a quarantined suffix steps the
counters past anything it could have issued, persisted as chained
`B` records (one id and/or token step each, so an appended `B`
cannot skip counters arbitrarily; a plain-CRC or multi-step `B`
is corruption), at the price of a counter gap after recovery.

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
only whole-file writes are compaction, quarantine copies, and
torn-tail/repair truncation (valid prefix plus its `B` records in
one replacement), all atomic replacements under the lock, so a
crash during any of them leaves the old file or the new one, never
a mixture — in particular never a truncated WAL with only part of
the counter advance applied. The lock is the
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

- **Torn tail** — a damaged suffix with no record-shaped successor
  after it: bytes with no terminating newline at end of file (crash
  mid-append), or a complete final record that is not valid UTF-8
  or fails its checksum with nothing shaped written after it (a
  sector hole in an append that was never acknowledged — the
  absence of a successor is the evidence it is the tail). The torn
  bytes are copied to `<path>.quarantine`, the WAL is atomically
  replaced with the valid prefix plus `B` counter-advance records
  stepping the id/token counters past anything the dropped record
  could have issued, and the queue opens on the prefix with
  `q.quarantined_bytes()` and `q.recovery_report()` (`TornTail`,
  first bad offset) reporting what was set aside.
- **Corrupt record** — damage a torn write cannot explain: a bad
  record with a record-shaped successor after it, a destroyed
  newline merging two records, a blank line, snapshot-internal
  damage, a format-generation downgrade, an out-of-range or
  oversized field, or a checksum-valid record describing an
  illegal state transition. Opening fails with `std.Malformed` at
  the record's byte offset, the invalid suffix is copied to
  `<path>.quarantine`, and the WAL itself is left untouched.
  Inspect the quarantine file, then call
  `Queue.repair_quarantine(path)` to replace the WAL with its valid
  prefix plus the counter advance and open again. Jobs described
  only by quarantined records are not recovered automatically.

One ambiguity is inherent in the torn-tail rule: a complete final
record whose checksum was damaged *after* it was acknowledged is
byte-identical to an unacknowledged sector-hole append, so it too
opens on the prefix with the record quarantined — the recovery
report is the operator signal to inspect the quarantine. What the
counter advance guarantees either way is that the dropped record's
id and fencing token are never reissued: a dropped enqueue is
recovered by the producer's idempotent retry under a fresh id, a
dropped ack/fail/dead-letter makes the job live again
(at-least-once), and a dropped lease/extension/recovery leaves the
job pending with the old holder's token fenced out. Distinguishing
acknowledged bit-rot from an unacknowledged hole would need a
high-water-mark/commit marker with a second sync per operation;
this package does not claim it (see Honest limits).

The same rules apply when a refresh during an operation finds damage
left by another writer: the suffix is quarantined and the operation
fails with `std.Malformed` instead of absorbing it. A torn tail is
also truncated (with its counter advance), so retrying the
operation proceeds; a corrupt suffix keeps failing until
`repair_quarantine` runs. A previous, different quarantine copy is
archived to `<path>.quarantine.<n>` before the new one lands, never
overwritten, so a second incident does not destroy the first
incident's evidence.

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
- Torn-tail classification is proven against byte/sector fault
  models and MemFs/real-filesystem tests, not against real power
  loss: no fault-filesystem or VM power-cut claim is made. As
  noted under Replay, acknowledged final-record bit-rot is
  indistinguishable from an unacknowledged sector hole without a
  high-water-mark/commit marker; the queue opens on the prefix,
  quarantines the record, fences its id/token, and reports
  `TornTail` — it does not silently pretend the record never
  existed, but it also cannot recover it automatically.
- Two torn-tail corners fail closed as corruption instead: the
  first operational append after a legacy (pre-trailer) snapshot
  prefix, if torn, needs `repair_quarantine` or compaction rather
  than opening on the prefix; and a genuine tail record whose
  fields literally spell the embedded-successor pattern (for
  example kind `#c123` with payload `E`) is refused as corrupt for
  operator repair, never silently dropped.
- Counter advance is unary — one `B` record per id/token step —
  and one recovery/repair is capped at
  `MAX_COUNTER_ADVANCE_STEPS` (4,000,000) steps. A quarantined
  suffix claiming counters further ahead (a crafted snapshot
  header, say) fails closed with `std.Malformed`, WAL untouched
  and quarantine preserved, instead of amplifying a few damaged
  bytes into an unbounded write; such a WAL needs manual operator
  intervention. Snapshot-shaped claims after an operational prefix
  are bounded by record count for the same reason — snapshot
  records only ever sit at the start of the file.
- Flushing covers the WAL file's contents, and creating the WAL
  flushes its parent directory so the name itself reaches stable
  storage; compaction and quarantine replacements flush the
  directory as part of their atomic rename. A previous, different
  quarantine copy is archived to `<path>.quarantine.<n>` before the
  new one lands, never overwritten. This is still one filesystem's
  promise: storage that lies about flush completion, or a network
  filesystem with broken locking/flush semantics, is outside it.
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

These codecs encode and decode whole frames and structures; the
blocking clients below own the stream assembly on top of them.
The covered surface is the one the clients speak (plus the
generic method-frame and request-frame envelopes for callers
encoding other methods themselves).

Both codecs are fail-closed: truncated input, a declared length above a
caller-supplied cap, an unknown frame or field type, invalid UTF-8 in a
string field, reserved bits set, or trailing bytes after a structure all
fail with `std.Malformed` instead of yielding a partial value. Encoders
validate ranges (a `shortstr` over 255 bytes, a basic method on channel 0,
a `frame-max` under the 4096 minimum, a negative Kafka api key or
version, a single ack/nack/reject of delivery tag 0) before writing
anything, and decoders mirror those checks -- including the SASL
PLAIN response shape and mechanism-name syntax in
connection.start-ok, so decode never accepts what encode refuses. Decoders
report how many bytes they consumed, so a caller buffering a stream can
keep the remainder for the next frame. The frame decoders also have
`*_classified` variants (`amqp_decode_frame_classified`,
`kafka_decode_request_frame_classified`,
`kafka_decode_response_frame_classified`) returning
`Result<_, DecodeError>`: `DecodeErrorKind.Truncated` means the bytes
are a valid prefix — buffer more and retry — while `.Corrupt` (bad
frame type, over-cap declaration, bad end octet, invalid contents of
a complete frame) means no suffix can fix it and the stream should be
abandoned. The codecs themselves open no socket; the client code below
owns the transport, sequencing and correlation ids on top of them.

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
entries per container (`AMQP_MAX_TABLE_ENTRIES`) are capped.
Exchange and queue declaration/bind/unbind/purge/delete, basic.get,
publisher-confirm selection, the tx class, and
connection.secure/secure-ok (the SASL challenge channel) have
encode/decode pairs in `amqp_api.blood`.

### Kafka

| Call | Meaning |
|---|---|
| `kafka_encode_request_frame(header, body)` / `kafka_decode_request_frame(data, flexible, max_size)` | Size-prefixed request framing. Header: api key, api version, correlation id, nullable client id, plus tagged fields for flexible api versions (request header v2 vs v1). |
| `kafka_encode_response_frame(correlation, flexible, body)` / `kafka_decode_response_frame(data, flexible, max_size)` | Response framing (header v0/v1). Responses carry no api key or version; the caller matches by correlation id and decodes the body as the request it sent. |
| `kafka_encode_varint` / `kafka_decode_varint` | Zig-zag varints over the full i64 range; overlong non-canonical encodings are rejected. |
| `kafka_encode_metadata_request_v9(correlation, client_id, req)` / `kafka_decode_metadata_request_v9(data, max_size)` | Metadata API (key 3) version 9 request: compact topic array (null = all topics), auto-create and authorized-operations flags. |
| `kafka_encode_metadata_response_v9(correlation, resp)` / `kafka_decode_metadata_response_v9(data, max_size)` | Metadata v9 response: brokers (host, port, rack), cluster id, controller, topics with partitions (leader, leader epoch, replicas, ISR, offline replicas) and authorized-operations fields. Body-only encode/decode pairs exist for both directions. |
| ApiVersions v3, SaslHandshake v1, SaslAuthenticate v1 body codecs (`kafka_api.blood`) | Negotiation and SASL exchange bodies; ApiVersions keeps the v0 response header, as the protocol requires. |
| `kafka_encode_record_batch(base_timestamp, records)` / `kafka_decode_record_batches(data)` | Record batch v2 with CRC-32C verification; compressed batches are refused by name (only compression `none` is implemented). |
| Produce v9 / Fetch v12 body codecs (`kafka_api.blood`) | Produce with per-partition base offsets; sessionless Fetch with decoded record batches. |

Metadata v9, Produce v9, Fetch v12 and ApiVersions v3 are the first
flexible version of each API, so they use compact strings/arrays and
tagged fields throughout; unknown tagged fields are skipped on decode
after bounds and ordering checks, as the protocol intends. Other
APIs (consumer groups, transactions, admin) and other versions of
these APIs are not covered; the generic request frame can carry them
if a caller encodes the body itself and states whether that version
is flexible.

## Clients: AMQP and Kafka (supported scope)

Blocking clients built on the codecs above. One client is one
connection used from one task at a time; methods return
`Result<_, str>`. Connecting needs `std.sys.Net`, `std.sys.Dns`,
`std.sys.Clock` and `std.sys.Random` (TLS keys and SCRAM nonces);
later calls need Net and Clock. Errors are plain strings — a broker
close carries its reply code and text, and a Kafka correlation-id
mismatch means the stream is desynchronised and the client should
be closed rather than reused. Reads and writes carry a stall budget
(the connect timeout, extended after AMQP tune to twice the
negotiated heartbeat when larger): a peer that goes silent past the
budget is a named timeout error, not a hang; zero connect timeout
with heartbeats disabled waits forever, explicitly. Frame and
response sizes are capped before buffering, and giant config values
(frame-max past the inbound cap, channel/heartbeat past the u16 wire
limit, Kafka response cap past the frame cap) are refused before
dialing. Nothing here moves jobs between the WAL and a broker, and
no delivery-semantics promise beyond the broker's own ack/confirm
is made.

### Authentication and TLS

Both clients take an optional `tls` config (`TlsConfig` in
`tls.blood`): TLS 1.3 only, X25519 key exchange, all three TLS 1.3
cipher suites, HelloRetryRequest, ALPN, KeyUpdate and close_notify.
Certificate authentication is mandatory and fail-closed: supply
trust anchors (`ca_certs`, DER) and/or a pinned leaf SPKI SHA-256
(`pinned_spki_sha256`); a config with neither is refused before
dialing, and there is no insecure-skip-verify mode and no TLS 1.2
fallback. Chain building verifies RSA PKCS#1 v1.5, RSA-PSS, ECDSA
P-256/P-384 and Ed25519 issuers, validity windows, CA basic
constraints and path length, key usage and extended key usage; the
leaf must carry a subjectAltName matching the server name
(single-label wildcard for DNS, exact for IP; CN fallback is
refused). There is no OCSP/CRL revocation checking. Client
certificates sign with Ed25519 only (`client_cert_chain` plus
`client_key_ed25519_seed`); a minimal TLS server half exists for
the fake-broker tests and presents an Ed25519 chain.

SASL mechanisms: AMQP PLAIN, AMQPLAIN, EXTERNAL (requires a TLS
client certificate) and SCRAM-SHA-256/512 over
connection.secure/secure-ok, with the server-final verifier checked
before tune is accepted; Kafka PLAIN and SCRAM-SHA-256/512 via
SaslHandshake/SaslAuthenticate. SCRAM channel binding (the `-PLUS`
mechanisms) is refused rather than silently downgraded. PLAIN and
AMQPLAIN send the password readable, so both clients refuse them
over plaintext to a non-loopback host: configure TLS, or use
SCRAM. Note that a stock RabbitMQ does not offer SCRAM; PLAIN,
AMQPLAIN and EXTERNAL are the mechanisms it speaks.

### AMQP client

Inside a function returning `Result<_, str>`, `?` propagates client
errors directly:

```blood
let config = bloodstack_queue.amqp_config("127.0.0.1")  // guest/guest, vhost "/"
let client = bloodstack_queue.amqp_connect(config)?     // Result<AmqpClient, str>
let _ = client.open_channel(1)?
let _ = client.declare_queue(1, bloodstack_queue.amqp_queue_declare("jobs"))?
let _ = client.publish_text(1, "", "jobs", "welcome@example.com")?
let tag = client.consume(1, "jobs", "", false)?
let delivery = client.next_delivery()?
let _ = client.ack(1, delivery.delivery_tag)?
let _ = client.close()?
```

`amqp_connect` runs the full handshake: protocol header,
connection.start/start-ok with the configured SASL mechanism
(refused up front if the broker does not offer it), tune
negotiation (the negotiated `channel_max` / `frame_max` /
`heartbeat_seconds` are readable on the client), and
connection.open for the configured virtual host. Broker-initiated
connection or channel close, at handshake or later, is answered
with close-ok and reported with its reply code and text. The
`guest`/`guest` defaults are for local development only.

| Call | Meaning |
|---|---|
| `amqp_config(host)` | Defaults: port 5672, guest/guest, vhost `/`, channel-max 2047, frame-max 131072, heartbeat 60s, 10s connect timeout, PLAIN, no TLS. Edit fields (`sasl_mechanism`, `tls`, ...) before connecting. |
| `amqp_connect(config) -> Result<AmqpClient, str>` | Dial (optionally TLS) and handshake. |
| `client.open_channel(n)` / `client.close_channel(n)` | Channel lifecycle; `n` is checked against the negotiated channel-max. |
| `client.declare_exchange(channel, amqp_exchange_declare(name, type))` / `client.delete_exchange(channel, name, if_unused)` | Exchange topology; declaration waits for declare-ok (`no_wait` declarations are refused). |
| `client.declare_queue(channel, amqp_queue_declare(name)) -> Result<AmqpQueueDeclareOk, str>` | Queue declaration with message/consumer counts. |
| `client.bind_queue` / `client.unbind_queue(channel, AmqpQueueBind)` | Binding management. |
| `client.purge_queue(channel, queue)` / `client.delete_queue(channel, queue, if_unused, if_empty)` | Returns the broker's message count. |
| `client.qos(channel, prefetch_count)` | basic.qos. |
| `client.publish(channel, exchange, routing_key, properties, body)` / `client.publish_text(...)` / `client.publish_mandatory(...)` | Publish, body chunked to the negotiated frame-max (which counts the 8 frame overhead bytes, inbound as well as outbound); a method/content-header frame that itself exceeds frame-max (oversized headers table) is refused before sending. Success means the frames were written. |
| `client.confirm_select(channel)` then `client.publish_confirm(...) -> Result<u64, str>` | Publisher confirms: waits for the broker ack of this publish's sequence number; a nack covering it is an error. |
| `client.consume(channel, queue, consumer_tag, no_ack) -> Result<str, str>` | Start consuming; returns the confirmed consumer tag. |
| `client.next_delivery() -> Result<AmqpDelivery, str>` | Wait for a delivery (heartbeats skipped; a basic.return is consumed and reported as an error). Deliveries that interleave while another call awaits its method-ok are stashed in arrival order (capped in count and in aggregate body bytes) and returned here first. |
| `client.get(channel, queue, no_ack) -> Result<Option<AmqpDelivery>, str>` | basic.get polling; `None` means the queue was empty. |
| `client.ack/nack/reject(channel, delivery_tag, ...)` | Settle a delivery. |
| `client.tx_select/tx_commit/tx_rollback(channel)` | Transaction class. |
| `client.cancel(channel, consumer_tag)` | Stop consuming. |
| `client.heartbeat()` | Send a heartbeat frame. Sending them on schedule is the caller's job. |
| `client.close()` | connection.close, wait for close-ok (draining in-flight frames), close the socket (TLS close_notify first when TLS is on). |

Not covered: automatic heartbeat scheduling, reconnection, and
consumer recovery. A dropped connection is an error; reconnect and
redeclare from the caller.

### Kafka client

```blood
let config = bloodstack_queue.kafka_config("127.0.0.1")
config.sasl_mechanism = "SCRAM-SHA-256"
config.username = "alice"
config.password = "wonderland"
let client = bloodstack_queue.kafka_connect(config)?    // Result<KafkaClient, str>
let produced = client.produce("jobs", 0,
    [bloodstack_queue.kafka_record_text(.None, "welcome")], 1700000000000, -1, 5000)?
let fetched = client.fetch("jobs", 0, produced.base_offset, 1048576, 1000)?
client.close()
```

`kafka_connect` dials one broker (optionally over TLS), negotiates
ApiVersions v3 and checks the broker supports the versions this
client speaks (Produce v9, Fetch v12, Metadata v9, and the SASL
APIs when authentication is configured; negotiation can be turned
off with `negotiate_api_versions = false` for brokers that predate
it), then runs SASL when a mechanism is configured. One client is
one broker connection: use `metadata` to find the partition leader
and connect there.

| Call | Meaning |
|---|---|
| `kafka_config(host)` | Defaults: port 9092, client id `bloodstack-queue`, 16 MiB response cap, 10s connect timeout, no auth, no TLS, ApiVersions negotiation on. |
| `kafka_connect(config) -> Result<KafkaClient, str>` | Dial, negotiate, authenticate. Negotiated ranges are readable as `client.api_versions`. |
| `client.api_versions() -> Result<KafkaApiVersionsResponse, str>` | Re-run ApiVersions v3. |
| `client.metadata(topics) -> Result<KafkaMetadataResponse, str>` | Metadata v9; `None` asks for every topic. |
| `client.produce(topic, partition, records, base_timestamp, acks, timeout_ms) -> Result<KafkaProducePartitionResponse, str>` | Produce v9, one partition, uncompressed v2 record batch; `acks` is -1, 0 or 1 (with 0 there is no broker confirmation to return — use `produce_request`). |
| `client.produce_request(KafkaProduceRequest)` | Produce v9, multiple topics/partitions. |
| `client.fetch(topic, partition, offset, partition_max_bytes, max_wait_ms) -> Result<KafkaFetchResult, str>` | Fetch v12, sessionless, read-committed; returns the partition response plus decoded record batches (CRC verified). |
| `client.fetch_request(KafkaFetchRequest)` | Fetch v12, multiple topics/partitions. |
| `client.request(api_key, api_version, flexible, body) -> Result<Vec<u8>, str>` | One round trip with correlation-id assignment and verification; returns the response body to decode as that api's response. |
| `client.close()` | Close the socket (TLS close_notify first when TLS is on). |

Not covered: bootstrap failover and leader redirect, consumer-group
membership and offset commits, idempotent or transactional
producer, and record compression (compressed batches from other
producers are refused by name on fetch). Retries are the caller's
job; a correlation-id mismatch means close the client.

## Development

```bash
blood check
blood test    # test suite, including deterministic AMQP/Kafka codec
              # fuzz, frame/job budget caps, and client tests
              # against scripted fake brokers on loopback
cd examples && blood run     # example worker
```

No official test count is claimed for this package yet. The
first public CI run on be91305 (run 52947839508, Blood 0.0.28)
passed `blood check` but did not pass `blood test`; a later
public CI run on 16e531b (run 52953156816) succeeded. Neither
run record publishes a per-test enumeration, so neither a
declared count nor a passed count is stated here, and the
green run does not by itself show how much of the declared
suite was discovered and executed. Earlier bare counts in this
README were carried over from earlier, smaller suites and no
longer matched the test declarations in the source; they are
withdrawn rather than relabelled. The count becomes official
only as passed_substantive from green public CI on a named SHA
with a pinned toolchain, published with its enumeration. CI is
a probe-non-gate pilot; no release claim rests on it.

The queue tests cover FIFO leasing, delayed jobs, ack/fail semantics
under fencing tokens, backoff timing and capping, dead-lettering and
requeue, reopen persistence, crash recovery of an unacked lease with
the old token fenced out, stale-worker rejection after lease expiry
and redelivery, lease extension, heartbeat and nack semantics,
expired-lease recovery and
dead-lettering, illegal live transitions writing no record, illegal
transition records failing replay, torn tails (including a split UTF-8
character and a checksum-damaged final record with no shaped
successor) quarantined and truncated with the count reported,
scan-ahead differential cases (middle damage, merged records,
downgrade tails and blank lines staying corrupt; stale holders
fenced after a dropped lease; dropped ids never reissued;
refresh torn-once versus corrupt-until-repair; forged counter
advance as corruption; atomic repair advance; snapshot-claim
amplification and the counter-advance cap failing closed), corrupt
records failing open explicitly with quarantine plus operator repair,
payload escaping, job size caps, idempotent enqueue (retry dedup
across writers/reopen, key conflicts, tombstones surviving
done+compaction until forgotten, duplicate-key records as
corruption, snapshot idempotency-id collisions and duplicate
snapshot lease tokens as corruption, an idempotent retry stamped
at the end of time), ack/fail rejection from ready and dead states, poison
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
skipping, a broker-refused handshake, AMQPLAIN topology with
publisher confirms (ack and nack), basic.get and transactions, AMQP
SCRAM over connection.secure, Kafka ApiVersions negotiation, metadata
round trips with correlation tracking and a correlation-id mismatch,
Kafka SCRAM with a produce/fetch round trip through a broker that
stores the batch, and TLS 1.3 handshakes for both clients (including
mTLS EXTERNAL and a wrong-anchor refusal) against the in-process TLS
server. SCRAM is checked against the RFC 7677 vector, record batches
against CRC corruption and compression refusal, and certificate
chains (RSA and ECDSA leaves) against wrong-host, expired and
wrong-anchor cases. The same clients were also run against an
independent Python/OpenSSL TLS 1.3 broker presenting an RSA leaf
(AMQP declare/bind/confirm/get and Kafka SCRAM produce/fetch), which
is how the middlebox-compatibility ChangeCipherSpec record real
stacks send was caught and handled. The codec tests
check encode and decode against byte fixtures computed from the
protocol layouts independently of this implementation (handshake,
publish, consume, deliver, content header, field tables, Metadata v9
request and response, varints), plus fail-closed cases: bad frame-end,
unknown types, oversized or truncated frames, truncated-vs-corrupt
classification, trailing bytes, reserved
flag bits, out-of-order tagged fields and invalid UTF-8. Deterministic
fuzz tests mutate fixed seed frames through the decoders and check
declared-length caps refuse oversized frames before allocation.

Requires Blood 0.0.29+. Blood is pre-alpha; APIs may change with the language.

## License

MIT (`SPDX-License-Identifier: MIT`; see [LICENSE](LICENSE) and
[NOTICE](NOTICE)).
