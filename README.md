# bloodstack-queue

A persistent job queue in **pure Blood Lang**: enqueue, lease, ack, fail with
exponential-backoff retry, dead-lettering, delayed jobs and a worker loop.
No FFI and no dependencies — persistence is an append-only write-ahead log
(WAL) file written through the standard filesystem layer.

Delivery is **at-least-once**: a job leased but never acked when the process
stops becomes ready again the next time the queue is opened, so handlers
should tolerate seeing a job more than once.

## Install

Vendor the package and add it as a path dependency in `package.blood`, or:

```bash
blood pkg add github:0xLulzSec/bloodstack-queue@v0.1.0 --name bloodstack_queue
```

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
the caller chooses). Delayed jobs, retry timing and tests are therefore
fully deterministic, with no clock dependency inside the queue.

## API

| Call | Meaning |
|---|---|
| `Queue.open(path)` | Open or create a queue at a WAL file; replays the log. Default backoff 1s → 60s cap. |
| `Queue.open_with(path, base_ms, max_ms)` | Same, with custom backoff base and cap. An empty path gives a volatile in-memory queue. |
| `q.enqueue(kind, payload, max_attempts, now_ms) -> u64` | Enqueue a job due now; returns its id. |
| `q.enqueue_at(kind, payload, max_attempts, run_at_ms) -> u64` | Enqueue a job due at a future time (delayed job). |
| `q.dequeue(now_ms) -> Option<Job>` | Lease the oldest due job (FIFO among due jobs); counts as one attempt. |
| `q.ack(id) -> bool` | Mark a job done. False for an unknown or already-acked id. |
| `q.fail(id, now_ms, error) -> Outcome` | `.Retrying` after backoff, `.DeadLettered` once attempts reach `max_attempts`, `.Unknown` otherwise. |
| `q.requeue_dead(id, now_ms) -> bool` | Return a dead-lettered job to ready with attempts reset. |
| `q.work(now_ms, max_jobs, handler) -> Stats` | Worker loop: drain due jobs through `handler: (Job) -> str`. |
| `q.dead_letters() -> Vec<Job>` | Jobs that exhausted their attempts, with `last_error` recorded. |
| `q.pending_count()` / `q.due_count(now_ms)` / `q.leased_count()` | Queue depth inspection. |
| `q.compact()` | Rewrite the WAL as a snapshot of live jobs plus the id counter. |
| `backoff_ms(base, max, attempt) -> u64` | The retry delay for a 1-based attempt: base, 2×base, 4×base, … capped. |

A `Job` carries `id`, `kind`, `payload`, `attempts`, `max_attempts`,
`run_at_ms` and `last_error`. Payloads are plain strings — encode structured
data however the application prefers. Tabs, newlines, percent signs and
unicode in `kind`/`payload` round-trip through the log unchanged.

## How persistence works

Every state change appends one record to the WAL **before** the in-memory
state changes, so a failed write leaves the queue untouched:

```text
E  <id>  <kind>  <payload>  <max_attempts>  <run_at_ms>     enqueue
L  <id>                                                     lease (dequeue)
A  <id>                                                     ack
F  <id>  <run_at_ms>  <error>                               fail, retry later
D  <id>  <error>                                            dead-letter
R  <id>  <run_at_ms>                                        requeue from dead
N  <next_id>  /  S  <full job snapshot>                     compaction
```

Fields are tab-separated with `%`-escaping, and each record ends with a
checksum. Opening a queue replays the log in order; replay stops at the
first record whose checksum does not verify, so a torn final write from a
crash is dropped and the queue recovers to the last complete record. The
torn tail is truncated from the log, keeping later appends readable. Job
ids are never reused, including across restarts and compaction.

Each append persists the whole log file, which keeps the format simple and
the recovery story exact; call `compact()` periodically on long-lived
queues to drop acked jobs and superseded records. One `Queue` instance per
WAL file at a time: concurrent writers to the same file are not coordinated.

## Example

```bash
blood run
```

Enqueues an email job, a flaky resize job and a delayed report, drains the
due jobs, retries the flaky one after its backoff, then reopens the queue
from its WAL file and compacts it:

```text
processed=2 succeeded=1 failed=1 dead=0
retry processed=1 succeeded=1
after reopen: pending=1 due=0 leased=0 dead=0
after compact: pending=1
```

## Development

```bash
blood check
blood test    # 15 tests
blood run     # example worker
```

The tests cover FIFO leasing, delayed jobs, ack/fail semantics, backoff
timing and capping, dead-lettering and requeue, reopen persistence, crash
recovery of an unacked lease, torn-tail and corrupt-record recovery,
payload escaping, the worker loop and compaction.

Requires Blood 0.0.28+. Blood is pre-alpha; APIs may change with the language.

## License

MIT. See [LICENSE](LICENSE).
