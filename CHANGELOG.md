# Changelog

All notable changes to this package are documented in this file.
The format follows Keep a Changelog, and versions follow semantic versioning.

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
