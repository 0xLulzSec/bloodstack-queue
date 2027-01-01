# Changelog

All notable changes to this package are documented in this file.
The format follows Keep a Changelog, and versions follow semantic versioning.

## [Unreleased]

## [0.5.0] - 2027-01-01

### Added

- Supported AMQP and Kafka clients (the L0/experimental label is
  retired for the scope below). Kafka: ApiVersions v3 negotiation
  on connect with support checks, SASL PLAIN and SCRAM-SHA-256/512,
  Produce v9 with v2 record batches (CRC-32C), Fetch v12 with batch
  decoding, alongside Metadata v9. AMQP: PLAIN, AMQPLAIN, EXTERNAL
  and SCRAM-SHA-256/512 (connection.secure, server-final verifier
  checked before tune) authentication, exchange/queue
  declare/bind/unbind/purge/delete, basic.get, publisher confirms
  with per-channel sequence tracking, mandatory publish, and the tx
  class. TLS 1.3 transport for both clients in pure Blood: X25519,
  all three cipher suites, HelloRetryRequest, ALPN, KeyUpdate,
  mandatory certificate authentication (trust anchors and/or SPKI
  pin, chain building for RSA/PSS/ECDSA/Ed25519 issuers, SAN
  hostname checks, no insecure-skip-verify, no TLS 1.2 fallback),
  Ed25519 client certificates, and a minimal server half for tests.
  PLAIN/AMQPLAIN are refused over plaintext to non-loopback hosts.
  Verified against scripted fake brokers, the RFC 7677 SCRAM
  vector, and an independent Python/OpenSSL TLS 1.3 broker with an
  RSA leaf (which caught the middlebox-compatibility
  ChangeCipherSpec record; it is now dropped in its exact form,
  capped). Honest residuals: no Kafka consumer groups, idempotent
  or transactional producer, record compression, bootstrap
  failover or leader redirect; no TLS 1.2, no key-exchange group
  but X25519, no OCSP/CRL, client-certificate signing Ed25519 only,
  hostname requires a SAN (no CN fallback); stock RabbitMQ does
  not offer SCRAM. Unaudited; no production broker run yet.

### Changed

- Breaking: `amqp_connect` and `kafka_connect` now also need
  `std.sys.Random`. `AmqpConfig` gains `sasl_mechanism` and `tls`;
  `KafkaConfig` gains `sasl_mechanism`, `username`, `password`,
  `tls` and `negotiate_api_versions` (all with defaults, so
  existing config literals keep working). CI repinned:
  `ubuntu-24.04` and `actions/checkout` by commit SHA, Blood
  0.0.29 installer hash-checked as before.

## [0.4.1] - 2027-01-01

### Changed

- Workspace toolchain pin moved from Blood 0.0.28 to Blood 0.0.29; package patch version bumped for the 0.0.29 retest. SHA256SUMS regenerated (workflow file excluded; it is landed separately).

### Fixed

- Client test wiring: fake-broker tests now provide `std.sys.Clock.Live` (client calls need `std.sys.Clock` for stall/heartbeat budgets), `Bytes.from_vec` receives `bytes.clone()` per its move convention, and linear clients in the giant-config test are consumed via `close`. `blood check` clean.

## [0.4.0] - 2026-12-31

### Fixed

- Differential scan/heartbeat/config residuals: job find/mutate is
  binary-search + in-place instead of a linear scan cloning every
  job per transition (O(n^2) over replay/settle), and snapshot `S`
  ids must strictly increase so jobs stay id-sorted. AMQP/Kafka
  client reads and writes carry a stall budget (connect timeout,
  extended to twice the negotiated AMQP heartbeat): a silent broker
  is a named heartbeat/read timeout instead of a hang, and client
  calls now also need `std.sys.Clock`. Giant AMQP/Kafka config
  (frame-max or response cap past the inbound cap, channel-max /
  heartbeat past the u16 wire limit, oversized vhost/credentials,
  out-of-range connect timeout) is refused before dialing instead
  of defeating the frame cap or failing tune-ok after auth.

- Differential compaction/idempotency/ack-fail and Kafka/AMQP/SASL
  residuals: snapshot replay now refuses one job id carrying two
  idempotency entries across its `S`/`K` records (the next
  compaction would have dropped the tombstone and lost the key,
  letting a producer retry duplicate the job) and two snapshot
  leases sharing one fencing token. An idempotent retry is
  deduplicated before its own schedule field is validated, so a
  retry stamped at `u64::MAX` returns the original id (the first
  write's schedule stands). `work()` counts a due job dead-lettered
  for an already-exhausted attempt budget in `Stats.dead_lettered`
  even though no handler ran. AMQP: connection.start-ok decode
  mirrors encode for the SASL PLAIN response shape and
  mechanism-name syntax; a single ack/nack/reject of delivery
  tag 0 is refused in both directions (tag 0 is ack-all only with
  `multiple`); the client caps inbound frame payloads at the
  negotiated frame-max minus its 8 overhead bytes, refuses a
  publish whose method/content-header frame exceeds frame-max
  before sending, and caps interleaved pending deliveries in
  aggregate body bytes as well as count. Kafka request encoding
  refuses negative api keys/versions, mirroring the decoder.

- Differential WAL tail classification (scan-ahead torn suffix +
  counter guard): a checksum/UTF-8-damaged suffix with no
  record-shaped successor after it is now a torn tail at open and
  on refresh — quarantined, truncated, opened on the valid prefix
  — instead of repeated corruption, while middle damage, a
  destroyed newline merging two records, blank lines,
  snapshot-internal damage, generation downgrades and
  checksum-valid illegal transitions stay corrupt with the WAL
  untouched. Truncating a quarantined suffix (torn recovery or
  `repair_quarantine`) now steps the id/token counters past
  anything the suffix could have issued, persisted as chained `B`
  counter-advance records (one step each; plain-CRC or multi-step
  `B` is corruption), so a dropped lease's fencing token and a
  dropped enqueue's id are never reissued — previously repair
  could reissue both and a stale holder could settle a later
  lease. Truncation plus the full `B` sequence is one atomic
  replacement, so a crash mid-repair leaves the old WAL (repair
  reruns, full advance recomputed) or the complete advance, never
  a partial one; repairing a damaged `B` sequence sums its steps
  instead of losing one. Snapshot-shaped counter claims after an
  operational prefix are bounded by record count, and one advance
  is capped at `MAX_COUNTER_ADVANCE_STEPS` (4,000,000), failing
  closed with the WAL untouched instead of amplifying a few
  damaged bytes into an unbounded write. Honest limits, now in
  the README: an acknowledged final record with a damaged
  checksum is byte-identical to an unacknowledged sector hole and
  opens on the prefix (quarantined, id/token fenced,
  `TornTail` reported; no high-water-mark claim, no power-loss
  proof), a torn first append after a legacy snapshot prefix
  stays corrupt for operator repair, and ids/tokens gain a gap
  after recovery/repair. Breaking: WALs containing `B` records
  are not readable by older readers (they fail closed); a
  deletion whose broken link is the final record is now reported
  as a torn tail rather than corruption.

- Audit fixes: lease deadlines cap at `u64::MAX - 1` in dequeue and
  extend/heartbeat, so a saturating `now + timeout` at the end of
  time no longer writes a WAL lease record replay itself rejects
  (self-corruption). `Queue.fail` judges staleness at the presented
  clock (fencing token still required) while scheduling the retry
  from the high-water mark, so a clock jump past the deadline and
  back no longer strands the job in `LEASED` with a false
  `.StaleLease`. Kafka i32-array decode checks the peer-controlled
  count by division instead of an overflowing `(count - 1) * 4`
  (checked arithmetic would trap: a peer-controlled crash, not a
  wrap). Creating the WAL now flushes its parent directory so the
  file name itself is durable, and a new quarantine archives a
  previous, different quarantine to `<path>.quarantine.<n>` instead
  of overwriting it.
  AMQP: a 0-byte content-body frame while body bytes remain is an
  error instead of an unbounded loop; deliveries/returns that
  interleave while awaiting a method-ok are stashed in arrival
  order for `next_delivery` (no channel confusion, no stream
  desync), method-oks on the wrong channel are refused, and
  close/qos/cancel/ack/nack/reject validate the channel. SASL PLAIN
  credentials containing NUL (or an empty user) are refused at
  connect and in `amqp_encode_connection_start_ok`, so a crafted
  credential cannot shift the PLAIN field boundary.

- Differential-review round 4 (crafted/legacy WAL closure, control
  bytes, identifier hygiene): replay now normalizes what live
  writers cap, so a legacy or crafted record can no longer make
  compaction write a snapshot its own replay rejects — a fail/dead/
  snapshot `last_error` over `MAX_JOB_ERROR_BYTES` is truncated on
  replay (empty fail/dead errors become the stored marker), a
  `run_at_ms` of `u64::MAX` in an enqueue/fail/recovery/requeue/
  snapshot record clamps one tick earlier, and a pre-0.4 tokenless
  lease's no-deadline sentinel is `u64::MAX - 1`, so compacting a
  shared queue holding a legacy lease reopens clean instead of
  failing as corruption. Every C0 control byte and DEL is now
  percent-escaped in WAL fields (canonical uppercase codes only on
  replay; raw controls in older WALs still replay), so payloads,
  kinds, keys and errors cannot inject a record or spoof a terminal
  inspecting the WAL/quarantine, and stored fail errors have
  terminal controls sanitized. New job kinds and idempotency keys
  reject combining marks (decomposed/NFD spellings), zero-width and
  bidirectional controls, and terminal control bytes — keys are
  compared byte-exactly, so a look-alike key fails loudly instead
  of silently duplicating a job; legacy keys still replay and
  deduplicate retries. Breaking: enqueueing a kind/key with those
  characters now fails with `std.Malformed`, and WAL records
  carrying control bytes are not readable by pre-round-4 readers
  (they fail closed on the new escape codes); records without
  control bytes are byte-identical.

### Fixed

- Differential-review round 3 (format monotonicity, hash chain,
  lease/poison caps, starvation, clock, idempotency window):
  replay now rejects any record from an older format generation
  than the log has reached — a pre-0.4 tokenless ack/fail/lease
  (legacy checksum or modern CRC) appended after a modern lease is
  corruption, never a fencing bypass, and current-generation
  shapes never carry the legacy checksum. Every new record is
  hash-chained (its `#c` checksum covers the previous record's
  checksum and its body under a fixed magic domain string), so
  deleting, reordering, editing or splicing records — including a
  dropped lease-extension the sequential checks alone would miss —
  fails replay; pre-chain logs migrate by chaining onto their last
  checksum with no rewrite, and a plain-CRC record after chained
  records is corruption. `max_attempts` is capped at
  `MAX_JOB_ATTEMPTS` (1000) on enqueue and replay; lease durations
  are capped at `MAX_LEASE_TIMEOUT_MS` (24h) in options,
  `dequeue_with_lease` and `extend_lease`, and replay rejects
  `u64::MAX` lease deadlines and over-cap deadline jumps, so a
  poison job or a dead holder cannot wedge the queue. Due jobs are
  leased longest-due first, then non-retries before retries, then
  lowest id, so a zero-backoff retry cannot starve a waiting job
  and new jobs cannot starve a retry. `fail` schedules its retry
  from the latest time the instance has seen, so a backward clock
  jump cannot make a retry instantly due; `enqueue_at` at
  `u64::MAX` is rejected. A dead-lettered job's idempotency key
  can be forgotten without purging the dead letter first, and
  forgetting clears the key from the old job so reuse plus a later
  requeue cannot put two live jobs under one key into compaction.
  Breaking: WALs written by this version are not readable by
  pre-chain readers (they fail closed on the first chained
  record); dequeue order changes from oldest-id-first to
  longest-due-first; `max_attempts` over 1000 and lease durations
  over 24h are now rejected.

- Differential-review hardening of the WAL/lease/compaction paths:
  a compaction snapshot torn mid-record or in its trailer, or with
  a corrupt record inside it, is corruption quarantining the whole
  snapshot from its header (one `repair_quarantine` then opens),
  never a torn tail opening as a silently smaller queue or a
  partial snapshot that fails the next open again. Sole-owner lease
  recovery at open is persisted as `V` records under the open lock,
  so other writers see recovered jobs ready and a refresh after
  another writer's append cannot resurrect a recovered lease.
  Replay now rejects counter headers after the first record,
  snapshot/tombstone records outside a declared snapshot or legacy
  snapshot prefix, snapshot ids/tokens at or past the header
  counters, id/token gaps, and leading-zero numbers.

### Added

- CRC-32C record checksums (`#c<value>`; legacy-checksum records
  still replay) and a snapshot-trailer CRC over every `S`/`K`
  record body, so an edited or reordered snapshot is corruption.
- Poisoned instances: a WAL write/sync failure (or the WAL
  vanishing under a live instance) poisons it (`q.is_poisoned()`);
  further operations fail until reopen instead of appending past an
  unreconciled tail.
- AMQP field tables accept float/double bit patterns, RabbitMQ
  unsigned 8/16/32-bit integers, and non-UTF-8 longstr values, with
  a per-container entry cap (`AMQP_MAX_TABLE_ENTRIES`).

- Idempotent enqueue: `enqueue_idempotent` / `enqueue_at_idempotent`
  with a persisted key (max 512 bytes). Same key + same
  kind/payload/max_attempts returns the original id and writes no
  record, across writers, reopen, completion and compaction (done
  jobs' keys are kept as `K` tombstone records);
  `forget_idempotency_key` drops a tombstone, `idempotent_job_id`
  inspects one. Key reuse for a different job is `std.Malformed`,
  and a duplicate-key record in the WAL is corruption.
- `purge_dead` / `purge_all_dead` (`P` record), `recovery_report()`
  (`RecoveryReport`/`TailStatus`), WAL size cap
  (`max_wal_bytes` option, default 1 GiB), and classified frame
  decoders (`amqp_decode_frame_classified`,
  `kafka_decode_*_frame_classified`) distinguishing truncated
  (buffer more) from corrupt (abandon stream) via `DecodeError`.
- Compaction snapshots declare their record count and close with a
  `T` trailer: a truncated snapshot fails replay as corruption
  instead of opening as a smaller queue.

### Changed

- Replay rejects lease/fail records past the attempt budget and
  ids/tokens at `u64::MAX`; Kafka zig-zag varints cover the full
  i64 range and overlong varint encodings are rejected.
- `work()` processes each job at most once per call, even with zero
  backoff. `requeue_dead` preserves `last_error`. Fail/nack errors
  are stored capped at `MAX_JOB_ERROR_BYTES` with a truncation
  marker; empty becomes `(no error message)`. Opening with
  `base_backoff_ms > max_backoff_ms` is rejected as a config error.
  `QueueOptions` gains `max_wal_bytes`; construct it via
  `queue_options()`.
- Honest-surface pass (Q-1): README drops the literal pinned
  install form (0 tags, 0 releases — vendor by path and record
  the commit SHA), downgrades the AMQP/Kafka codec and client
  labelling to experimental L0 (not a supported client, no
  WAL-to-broker bridge, outside the first tagged release,
  fake-broker loopback tests only, guest/PLAIN
  local-development warning added), and withdraws the bare test
  count until `passed_substantive` is published from green
  public CI on a named SHA with its enumeration; the first
  public CI run on `be91305` (run 52947839508) passed check but
  did not pass test, and a later run on `16e531b` (run
  52953156816) succeeded without publishing a per-test
  enumeration. The version headings below are local development
  milestones, not published releases. Text only; no code or WAL
  format change.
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

Tested with Blood toolchain 0.0.28. (Test count withdrawn.)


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
  (46 tests total as recorded at that milestone; superseded as a
  current count — see Unreleased above). The package now declares
  the `Net` capability, with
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
