# Changelog

All notable changes to this package are documented in this file.
The format follows Keep a Changelog, and versions follow semantic versioning.

## [0.4.0] - 2026-12-31

### Added

- Lease deadlines and fencing tokens: `dequeue` stamps each lease with
  a strictly increasing `lease_token` and `lease_deadline_ms` (30s by
  default, `lease_timeout_ms` in options or per lease via
  `dequeue_with_lease`). Expired leases are re-leased under a new
  token, or dead-lettered when the attempt budget is exhausted.
  `extend_lease` moves a live deadline forward for the current holder,
  `heartbeat` extends it by the configured timeout, `nack` is the
  negative-acknowledgement spelling of `fail`, and
  `recover_expired_leases(now_ms)` releases past-deadline leases
  explicitly without touching live ones.
- Single-owner mode: `Queue.open_exclusive` returns an
  `ExclusiveQueue` holding the WAL file lock for its whole lifetime;
  `ExclusiveQueue.close(move owner)` releases it and returns the plain
  queue.
- Explicit replay damage handling: a torn final record is copied to
  `<path>.quarantine`, truncated from the WAL, and reported through
  `quarantined_bytes()`; a corrupt complete record fails open with
  `std.Malformed`, quarantines the invalid suffix, and leaves the WAL
  untouched until `Queue.repair_quarantine(path)` truncates it to the
  valid prefix. Refresh during an operation reports damage the same
  way instead of absorbing it.
- Job size budgets: kind and payload caps
  (`MAX_JOB_KIND_BYTES`, `MAX_JOB_PAYLOAD_BYTES`) enforced on enqueue
  and replay. Deterministic codec fuzz tests and declared-length cap
  tests. `Job.state_name()` and `quarantine_path(path)`.

### Changed

- Breaking: `ack(id, lease_token, now_ms)` and
  `fail(id, lease_token, now_ms, error)` require the current fencing
  token before the lease deadline. A stale worker can no longer settle
  a re-leased job. `fail` gains `.StaleLease` and
  `.IllegalTransition` outcomes; illegal transitions are rejected with
  no record written, and replay validates every record's transition,
  token monotonicity, and field ranges. Pre-0.4 WAL records without
  token fields still replay.
- Durability is on by default: every append is flushed to stable
  storage before its operation returns, on every open path.
  `durable: false` in options opts out explicitly. Appends still write
  only the new record; compaction and quarantine copies are atomic,
  flushed replacements.
- `recover_leases(now_ms)` now releases only leases past their
  deadline, never live ones. Empty kind, oversized kind/payload, and
  `max_attempts` of 0 are rejected instead of coerced.
- Library shape for registry listing: removed `entry` from the
  library manifest, declared `caps: []` (smallest true set; see
  manifest), moved the example program to the `examples/` workspace
  member, and pinned the toolchain in `workspace.blood`.

Tested with Blood toolchain 0.0.28 (61 tests).

## [0.3.0] - 2026-12-31

### Added

- Multi-writer safety: several `Queue` instances or processes may share
  one WAL file. Mutating operations take an exclusive advisory file lock
  and refresh from the log under it, so ids stay unique, records are not
  lost, and leases are not handed out twice. `Queue.open_shared` leaves
  unacked leases leased; `q.recover_leases(now_ms)` releases them
  explicitly, and `q.reload()` refreshes the inspection snapshot.
- `QueueOptions` with `Queue.open_with_options`, plus
  `Queue.open_durable` / `open_with_durable` for a stable-storage flush
  after every record.
- AMQP 0-9-1 wire codec: protocol header, frames, connection/channel
  handshake structures, basic publish/consume/deliver/ack/nack/reject,
  content header properties, field tables, and whole-message publish
  assembly with body chunking.
- Kafka wire codec: size-prefixed request/response framing with flexible
  and non-flexible headers, zig-zag varints, and a Metadata API version 9
  request/response codec.
- Blocking AMQP client: PLAIN handshake with tune negotiation, channel
  open/close, qos, publish chunked to the negotiated frame-max, consume
  with delivery reading, ack/nack/reject, cancel, heartbeat and clean
  close; broker-initiated close is answered and reported.
- Blocking Kafka client: connect with timeout, correlation-id tracking
  and verification, generic request/response round trips, and Metadata
  API v9.
- Byte-fixture and fail-closed codec tests, interleaved multi-writer and
  crash-recovery tests, and fake-broker client tests over loopback TCP
  (46 tests total). The package now declares the `Net` capability, with
  `Scheduler` as a test-only capability for the fake brokers.

### Changed

- Appends write only the new record instead of rewriting the whole log.
  Refresh after another writer's append applies just the new suffix;
  compaction replaces the WAL atomically under the lock.
- Torn or corrupt WAL tails — including a tail splitting a UTF-8
  character — are truncated from the file on open and on refresh, not
  just ignored in memory.

## [0.1.0] - 2026-12-31

### Added

- Append-only write-ahead log persistence with replay on open.
- Enqueue, lease, ack, and fail with exponential-backoff retry.
- Dead-lettering, delayed jobs, and a worker loop.
- At-least-once delivery with explicit, deterministic time inputs.

Tested with Blood toolchain 0.0.28.
