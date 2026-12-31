# Changelog

All notable changes to this package are documented in this file.
The format follows Keep a Changelog, and versions follow semantic versioning.

## [Unreleased]

### Added

- AMQP 0-9-1 wire codec: protocol header, frames, connection/channel
  handshake structures, basic publish/consume/deliver/ack/nack/reject,
  content header properties, field tables, and whole-message publish
  assembly with body chunking.
- Kafka wire codec: size-prefixed request/response framing with flexible
  and non-flexible headers, zig-zag varints, and a Metadata API version 9
  request/response codec.
- Byte-fixture and fail-closed tests for both codecs (30 tests total).

## [0.1.0] - 2026-12-31

### Added

- Append-only write-ahead log persistence with replay on open.
- Enqueue, lease, ack, and fail with exponential-backoff retry.
- Dead-lettering, delayed jobs, and a worker loop.
- At-least-once delivery with explicit, deterministic time inputs.

Tested with Blood toolchain 0.0.28.
