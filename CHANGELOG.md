# Changelog

All notable changes to this package are documented in this file.
The format follows Keep a Changelog, and versions follow semantic versioning.

## [Unreleased]

## [0.1.0] - 2026-12-31

### Added

- Append-only write-ahead log persistence with replay on open.
- Enqueue, lease, ack, and fail with exponential-backoff retry.
- Dead-lettering, delayed jobs, and a worker loop.
- At-least-once delivery with explicit, deterministic time inputs.

Tested with Blood toolchain 0.0.28.
