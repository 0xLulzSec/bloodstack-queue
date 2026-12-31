# bloodstack-queue

A persistent job queue in **pure Blood Lang**: enqueue, lease, ack, fail with
exponential-backoff retry, dead-lettering, delayed jobs and a worker loop.
No FFI and no dependencies — persistence is an append-only write-ahead log
(WAL) file written through the standard filesystem layer.

It also carries byte-level wire codecs for two broker protocols —
**AMQP 0-9-1** and **Kafka** — plus blocking TCP clients built on them:
an AMQP client that handshakes, publishes and consumes, and a Kafka
client that tracks correlation ids and reads cluster metadata. See
[Clients](#clients-amqp-and-kafka) and
[Wire codecs](#wire-codecs-amqp-0-9-1-and-kafka) for exactly what they do
and do not cover.

Delivery is **at-least-once**: a job leased but never acked when the process
stops becomes ready again on recovery, so handlers should tolerate seeing
a job more than once.

## Install

Vendor the package and add it as a path dependency in `package.blood`, or:

```bash
blood pkg add github:0xLulzSec/bloodstack-queue@v0.3.0 --name bloodstack_queue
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
| `Queue.open_shared(path)` | Open for sharing one WAL between writers: unacked leases stay leased instead of being recovered. |
| `Queue.open_durable(path)` / `Queue.open_with_durable(path, base_ms, max_ms)` | Flush every record to stable storage before the operation returns. |
| `Queue.open_with_options(path, options)` | All knobs at once (`QueueOptions` from `queue_options()`: backoff, `durable`, `recover_leases`). |
| `q.reload()` | Refresh this instance's snapshot from the WAL, picking up other writers' changes. |
| `q.recover_leases(now_ms) -> u64` | Release every outstanding lease back to ready; returns how many. The multi-writer crash-recovery path. |
| `q.enqueue(kind, payload, max_attempts, now_ms) -> u64` | Enqueue a job due now; returns its id. |
| `q.enqueue_at(kind, payload, max_attempts, run_at_ms) -> u64` | Enqueue a job due at a future time (delayed job). |
| `q.dequeue(now_ms) -> Option<Job>` | Lease the oldest due job (FIFO among due jobs); counts as one attempt. |
| `q.ack(id) -> bool` | Mark a job done. False for an unknown or already-acked id. |
| `q.fail(id, now_ms, error) -> Outcome` | `.Retrying` after backoff, `.DeadLettered` once attempts reach `max_attempts`, `.Unknown` otherwise. |
| `q.requeue_dead(id, now_ms) -> bool` | Return a dead-lettered job to ready with attempts reset. |
| `q.work(now_ms, max_jobs, handler) -> Stats` | Worker loop: drain due jobs through `handler: (Job) -> str`. |
| `q.dead_letters() -> Vec<Job>` | Jobs that exhausted their attempts, with `last_error` recorded. |
| `q.pending_count()` / `q.due_count(now_ms)` / `q.leased_count()` | Queue depth inspection, as of the last operation or `reload()`. |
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
V  <id>  <run_at_ms>                                        lease recovery
N  <next_id>  /  S  <full job snapshot>                     compaction
```

Fields are tab-separated with `%`-escaping, and each record ends with a
checksum. Opening a queue replays the log in order; replay stops at the
first record that is incomplete, not valid UTF-8, or fails its checksum,
so a torn final write from a crash is dropped and the queue recovers to
the last complete record. The torn tail is truncated from the file itself
on open and on refresh, keeping later appends readable. Job ids are never
reused, including across restarts and compaction.

Each append writes **only the new record** (append mode), never the whole
log; call `compact()` periodically on long-lived queues to drop acked jobs
and superseded records. Compaction replaces the WAL atomically under the
lock, so a crash mid-compaction leaves either the old log or the snapshot.

### Multiple writers

Several `Queue` instances — in one process or many — may share one WAL
file. Open them with `Queue.open_shared(path)`. Every mutating operation
takes an exclusive advisory file lock on the WAL (`std.sys.Fs.lock_path`,
blocking on a real filesystem) and, under that lock, refreshes its
in-memory state if another writer changed the log: appended records are
applied incrementally, and a rewritten log (compaction, torn-tail repair)
is replayed in full. Ids are therefore never duplicated, records are
never lost or interleaved, and a job leased by one writer is not leased
again by another. The lock is held only for the operation itself, never
while a `work()` handler runs. Inspection counts are a snapshot as of the
last operation or `reload()`.

Lease recovery is deliberately split by ownership:

- `Queue.open` / `open_with` (the defaults) are the sole-owner restart
  path: unacked leases become ready again at open. Do not use them while
  other writers may hold leases — a starting instance would steal them.
- `Queue.open_shared` leaves leases leased. When a writer dies holding
  leases, call `q.recover_leases(now_ms)` once it is known to be gone (or
  its leases have outlived a timeout you choose); attempts and
  `last_error` are preserved, so a repeatedly crashing job still
  dead-letters through `fail()`.

The lock is advisory: it coordinates writers that use this library, on a
filesystem with working `flock`-style locking. A writer that edits the
WAL by hand, or a network filesystem with broken locking, is outside the
guarantee.

### Durability

By default appends are process-crash safe but leave flushing to the
operating system, so a power loss can drop recent records (a torn tail is
still detected and truncated on recovery). `Queue.open_durable` flushes
every record to stable storage before the operation returns, at the cost
of one flush per operation. If a write or flush fails part-way, the
operation reports an error and the in-memory state is unchanged, but a
record that did reach the file is picked up by the next refresh — one
more reason handlers must tolerate at-least-once delivery.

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

## Wire codecs: AMQP 0-9-1 and Kafka

Both codecs are fail-closed: truncated input, a declared length above a
caller-supplied cap, an unknown frame or field type, invalid UTF-8 in a
string field, reserved bits set, or trailing bytes after a structure all
fail with `std.Malformed` instead of yielding a partial value. Encoders
validate ranges (a `shortstr` over 255 bytes, a basic method on channel 0,
a `frame-max` under the 4096 minimum) before writing anything. Decoders
report how many bytes they consumed, so a caller buffering a stream can
keep the remainder for the next frame. The codecs themselves open no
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

Field tables support long string, signed 8/16/32/64-bit integers, boolean,
timestamp, decimal, nested table, array, byte array and void values
(`AmqpField`, with `amqp_field_str/i32/i64/bool` constructors). Float and
double table values are rejected on decode rather than skipped, since an
unrecognised type has no trustworthy length. Exchange and queue
declaration, transactions and publisher confirms are not covered; the
generic method-frame envelope can carry them if a caller encodes the
arguments itself.

### Kafka

| Call | Meaning |
|---|---|
| `kafka_encode_request_frame(header, body)` / `kafka_decode_request_frame(data, flexible, max_size)` | Size-prefixed request framing. Header: api key, api version, correlation id, nullable client id, plus tagged fields for flexible api versions (request header v2 vs v1). |
| `kafka_encode_response_frame(correlation, flexible, body)` / `kafka_decode_response_frame(data, flexible, max_size)` | Response framing (header v0/v1). Responses carry no api key or version; the caller matches by correlation id and decodes the body as the request it sent. |
| `kafka_encode_varint` / `kafka_decode_varint` | Zig-zag varints. |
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
`std.sys.Net` plus `std.sys.Dns`. Errors are plain strings — a broker
close carries its reply code and text, and a Kafka correlation-id
mismatch means the stream is desynchronised and the client should be
closed rather than reused. Reads block until a full frame arrives or the
peer closes; there is a connect timeout but no read timeout yet, and no
TLS. Frame and response sizes are capped before buffering.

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
| `amqp_config(host)` | Defaults: port 5672, guest/guest, vhost `/`, channel-max 2047, frame-max 131072, heartbeat 60s, 10s connect timeout. Edit fields before connecting. |
| `amqp_connect(config) -> Result<AmqpClient, str>` | Dial and handshake. |
| `client.open_channel(n)` / `client.close_channel(n)` | Channel lifecycle; `n` is checked against the negotiated channel-max. |
| `client.qos(channel, prefetch_count)` | basic.qos. |
| `client.publish(channel, exchange, routing_key, properties, body)` / `client.publish_text(...)` | Publish, body chunked to the negotiated frame-max. No publisher-confirm wait: success means the frames were written. |
| `client.consume(channel, queue, consumer_tag, no_ack) -> Result<str, str>` | Start consuming; returns the confirmed consumer tag. |
| `client.next_delivery() -> Result<AmqpDelivery, str>` | Wait for a delivery (heartbeats skipped; a basic.return is consumed and reported as an error). |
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
| `kafka_config(host)` | Defaults: port 9092, client id `bloodstack-queue`, 16 MiB response cap, 10s connect timeout. |
| `kafka_connect(config) -> Result<KafkaClient, str>` | Dial one broker. |
| `client.metadata(topics) -> Result<KafkaMetadataResponse, str>` | Metadata v9; `None` asks for every topic. |
| `client.request(api_key, api_version, flexible, body) -> Result<Vec<u8>, str>` | One round trip with correlation-id assignment and verification; returns the response body to decode as that api's response. |
| `client.close()` | Close the socket. |

Not covered: ApiVersions negotiation, SASL, TLS, produce/fetch, consumer
groups, record batches, broker failover and retries.


## Development

```bash
blood check
blood test    # 46 tests
blood run     # example worker
```

The tests cover FIFO leasing, delayed jobs, ack/fail semantics, backoff
timing and capping, dead-lettering and requeue, reopen persistence, crash
recovery of an unacked lease, torn-tail (including a split UTF-8
character) and corrupt-record recovery with on-disk truncation, payload
escaping, the worker loop and compaction. Multi-writer tests interleave
two instances on one WAL — unique ids, no lost records, no double lease,
shared-open lease protection, explicit lease recovery, compaction racing
another writer's enqueue, append-only growth, and proof that operations
take the file lock. Client tests run scripted fake brokers in forked
tasks over loopback TCP: the AMQP handshake with tune negotiation, a
publish body chunked to a small negotiated frame-max, consume/deliver/
ack, heartbeat skipping, a broker-refused handshake, Kafka metadata
round trips with correlation tracking, and a correlation-id mismatch. The codec tests check
encode and decode against byte fixtures computed from the protocol
layouts independently of this implementation (handshake, publish,
consume, deliver, content header, field tables, Metadata v9 request and
response, varints), plus fail-closed cases: bad frame-end, unknown types,
oversized or truncated frames, trailing bytes, reserved flag bits,
out-of-order tagged fields and invalid UTF-8.

Requires Blood 0.0.28+. Blood is pre-alpha; APIs may change with the language.

## License

MIT. See [LICENSE](LICENSE).
