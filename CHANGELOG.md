# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Added

- Wire-protocol primitives in `protocol/`: `Wire_Reader`, `Wire_Writer`,
  big-endian integer / nullable-string / nullable-bytes / array / varint
  helpers, the full Kafka `Api_Key` enum, and CRC-32C.
- v2 RecordBatch encode / decode with full CRC verification.
- Per-API protocol packages with paired `*_destroy` procs and roundtrip
  tests: `apiversions`, `metadata`, `produce`, `fetch`, `listoffsets`,
  `findcoordinator`, `joingroup`, `syncgroup`, `heartbeat`, `leavegroup`,
  `offsetcommit`, `offsetfetch`, `initproducerid`, `addpartitionstotxn`,
  `addoffsetstotxn`, `endtxn`, `txnoffsetcommit`, `createtopics`,
  `deletetopics`, `listgroups`, `describegroups`, `saslhandshake`,
  `saslauthenticate`.
- `kafka.Conn`: TCP framing + correlation-id matching, single-mutex
  synchronous round-trip, fail-closed on transport error.
- `kafka.Dialer`: PLAINTEXT dial with per-Conn read / write timeouts.
- `kafka.Transport`: thread-safe Conn pool keyed by broker address with
  dial-on-demand and explicit eviction.
- `kafka.Writer`: per-call Produce v3 round-trip with deterministic
  partition-ordered request bodies and surfaced broker error codes.
- `kafka.Reader`: single-partition Fetch v5 loop with internal
  RecordBatch buffering and `Reader_Error.No_Messages` /
  `Offset_Out_Of_Range` sentinels.
- `kafka.Balancer` vtable with concrete `Round_Robin`, `Hash` (FNV-1a),
  `Murmur2` (Apache Kafka Java compatible), and `Crc32` (CRC32-IEEE)
  implementations; the 11 canonical murmur2 test vectors from
  librdkafka are pinned as regression tests.
- `kafka.Codec` scaffold; `None` passes through, `Gzip` can decompress
  via `core:compress/gzip`. Snappy / Lz4 / Zstd return `.Unsupported`
  until Phase 4 FFI bindings land.
- `kafka.Mechanism` SASL abstraction with `Sasl_Plain` and a
  `conn_sasl_authenticate` driver that runs the full SaslHandshake +
  SaslAuthenticate loop.
- Conn-level helpers wrapping each protocol package:
  `conn_api_versions`, `conn_metadata`, `conn_find_coordinator`,
  `conn_join_group`, `conn_sync_group`, `conn_heartbeat`,
  `conn_leave_group`, `conn_offset_commit`, `conn_offset_fetch`.
- 108 Kafka broker error codes as a typed `Error` enum, surfaced
  through the `Conn_Error` union along with transport (`Net_Error`),
  wire-format (`proto.Wire_Error`), and consume-side (`Reader_Error`)
  variants.
- Runnable `examples/` covering api-versions, metadata, producer, and
  consumer.
- GitHub Actions `lint` and `test` workflows running `make check` and
  `make test` against the pinned Odin nightly.

### Deferred

- Auto-discovery of partition count / leader broker in `Writer` and
  `Reader` (planned alongside the per-call `Transport.round_trip`).
- Batching, async mode, retries, and idempotent producer in `Writer`.
- High-level `Consumer_Group` orchestrating the existing
  joingroup / syncgroup / heartbeat / leavegroup helpers.
- Compact / flexible request encodings used by the newest version of
  several APIs (joingroup v6+, createtopics v5+, etc.).
- TLS via FFI to OpenSSL.
- SCRAM-SHA-256 / SCRAM-SHA-512 mechanisms.
- Compression encoders for gzip / snappy / lz4 / zstd.
- The long tail of admin APIs (describeconfigs, alterconfigs, ACLs,
  quotas, scram-credentials, electleaders, partition reassignments).
