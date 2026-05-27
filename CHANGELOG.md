# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

### Kafka 4.3.0 support (in progress)

- `Api_Key` enum extended with every key Kafka 3.x and 4.x added,
  including `Consumer_Group_Heartbeat`, `Consumer_Group_Describe`,
  `Describe_Cluster`, `Describe_Topic_Partitions`, `Vote`,
  `Describe_Quorum`, and the Raft-voter pair. `api_key_name` covers
  all new variants.
- `Error` enum extended with Kafka 4.x codes 107-126
  (`Ineligible_Replica` through `Telemetry_Too_Large`).
- KIP-482 tagged-field helpers (`read_tagged_fields` /
  `write_empty_tagged_fields`) and `read_uuid` / `write_uuid` in
  `protocol/protocol.odin`. `api_flexible_from` /
  `api_is_flexible` centralise the per-API flexible-encoding cutoff
  table.
- `Conn` request and response header paths automatically switch
  between header v1 (legacy) and header v2 (tagged-fields trailer)
  driven by `api_is_flexible`. ApiVersions is the spec-mandated
  exception that keeps response header v0.
- `protocol/apiversions` v3 (flexible-encoded, client-software identity
  pair).
- Metadata `Response_Topic.topic_id` (KIP-516 UUID) field populated
  by Kafka 4.x v10+ responses.
- `kafka/topic_id_cache.odin`: thread-safe `Topic_Id_Cache` populated
  from Metadata responses; consulted by future Fetch v13+ to route
  by topic UUID instead of by name.
- `protocol/consumergroupheartbeat` and `protocol/consumergroupdescribe`
  (KIP-848 next-generation consumer-group protocol, default on
  Kafka 4.x). Flexible-only.
- `kafka.Consumer_Group_Next` orchestrator drives the KIP-848 single
  rolling RPC: one ConsumerGroupHeartbeat per tick replaces the
  classic JoinGroup / SyncGroup / Heartbeat triplet. Coexists with
  the existing classic `Consumer_Group`; callers pick whichever
  matches their broker.
- `protocol/describecluster` (API 60, KIP-700 / KIP-919) plus a
  `conn_describe_cluster` helper. Leaner alternative to Metadata
  when only the broker list + cluster id are needed.
- CI integration matrix now runs against Kafka 4.3.0 alongside 2.7.0
  / 2.8.1 / 3.7.0.

#### Deferred from the Kafka 4.3.0 line

- Flexible-encoding (KIP-482) bumps on the remaining ~30 protocol
  packages. Kafka 4.3 still accepts every pre-flexible version we
  already support, so produce / consume / classic-group flows work
  unchanged; the flexible bumps unlock newer wire versions but
  aren't required for compatibility.
- `DescribeTopicPartitions` (API 75), `DescribeProducers` (API 61),
  `DescribeTransactions` (API 65), `ListTransactions` (API 66).

### Added

- Wire-protocol primitives in `protocol/`: `Wire_Reader`, `Wire_Writer`,
  big-endian integer / nullable-string / nullable-bytes / array / varint
  helpers, the full Kafka `Api_Key` enum, and CRC-32C.
- v2 RecordBatch encode / decode with full CRC verification.
- 32 per-API protocol packages with paired `*_destroy` procs and
  roundtrip tests, covering the core data plane (`apiversions`,
  `metadata`, `produce`, `fetch`, `listoffsets`), consumer-group
  membership (`findcoordinator`, `joingroup`, `syncgroup`, `heartbeat`,
  `leavegroup`, `offsetcommit`, `offsetfetch`), transactions
  (`initproducerid`, `addpartitionstotxn`, `addoffsetstotxn`, `endtxn`,
  `txnoffsetcommit`), SASL (`saslhandshake`, `saslauthenticate`), and
  admin (`createtopics`, `deletetopics`, `createpartitions`,
  `alterconfigs`, `describeconfigs`, `listgroups`, `describegroups`,
  `deletegroups`, `createacls`, `describeacls`, `deleteacls`,
  `electleaders`, `offsetdelete`).
- `kafka.Conn`: TCP framing + correlation-id matching, single-mutex
  synchronous round-trip, fail-closed on transport error.
- `kafka.Dialer`: PLAINTEXT dial with per-Conn read / write timeouts.
- `kafka.Transport`: thread-safe Conn pool keyed by broker address with
  dial-on-demand and explicit eviction.
- `kafka.Writer`: per-call Produce v3 round-trip with deterministic
  partition-ordered request bodies, surfaced broker error codes, and
  on-demand partition-count discovery via Metadata when the caller
  uses `writer_make_auto`.
- `kafka.Reader`: single-partition Fetch v5 loop with internal
  RecordBatch buffering and `Reader_Error.No_Messages` /
  `Offset_Out_Of_Range` sentinels.
- `kafka.Balancer` vtable with concrete `Round_Robin`, `Hash` (FNV-1a),
  `Murmur2` (Apache Kafka Java compatible), and `Crc32` (CRC32-IEEE)
  implementations. The 11 canonical murmur2 test vectors from
  librdkafka are pinned as regression tests.
- `assign_range` and `assign_round_robin` group-level partition
  assigners with the canonical even-split / uneven-extras /
  partial-subscription regression cases.
- `kafka.Consumer_Group` orchestrator composing the join / lead / sync /
  heartbeat / commit / leave lifecycle over the underlying protocol
  packages.
- `kafka.Consumer` high-level facade fanning out one Reader per
  assigned (topic, partition) and exposing a single
  `consumer_read_message` procedure that round-robins across them.
- `kafka.Codec` scaffold with `codec_for(c)` lookup and `codec_register`
  override; None passes through and Gzip can decompress through
  `core:compress/gzip` out of the box.
- `compress/snappy`, `compress/lz4`, `compress/zstd`: opt-in FFI
  packages wrapping libsnappy, liblz4, and libzstd with the codec
  shape `codec_register` accepts. Each is unlocked at link time by
  importing the package; programs that do not use them pay no
  C-library dependency.
- `kafka.Mechanism` SASL abstraction with `Sasl_Plain`,
  `Sasl_Scram` (SCRAM-SHA-256 / SCRAM-SHA-512 backed by core:crypto's
  PBKDF2 + HMAC, validated against the RFC 7677 worked example), and
  a `conn_sasl_authenticate` driver that runs the full SaslHandshake +
  SaslAuthenticate loop.
- `kafka/tls`: opt-in OpenSSL FFI scaffold (TLS_client_method,
  SSL_CTX_new, SSL_connect, SSL_read, SSL_write) plus a Tls_Stream
  wrapper around a TCP socket. Programs needing TLS link with -lssl.
- Conn-level helpers wrapping each protocol package:
  `conn_api_versions`, `conn_metadata`, `conn_find_coordinator`,
  `conn_join_group`, `conn_sync_group`, `conn_heartbeat`,
  `conn_leave_group`, `conn_offset_commit`, `conn_offset_fetch`,
  `conn_create_topics`, `conn_delete_topics`, `conn_list_groups`,
  `conn_describe_groups`.
- 108 Kafka broker error codes as a typed `Error` enum, surfaced
  through the `Conn_Error` union along with transport (`Net_Error`),
  wire-format (`proto.Wire_Error`), and consume-side (`Reader_Error`)
  variants.
- Runnable `examples/` covering api-versions, metadata, producer,
  consumer, and consumer-group.
- GitHub Actions `lint` workflow plus a two-job `test` workflow: a
  unit job that runs `make test` without a broker, and an integration
  matrix that spins Kafka 2.7.0 / 2.8.1 / 3.7.0 up under docker-compose
  and runs the same suite against each.

### Deferred

- Batching, async mode, retries, and idempotent producer in `Writer`.
- Sticky and cooperative-sticky group assigners; the `Group_Balancer`
  vtable shape that would let users plug in their own.
- Compact / flexible request encodings used by the newest version of
  several APIs (joingroup v6+, createtopics v5+, etc.).
- A native gzip encoder (Odin's stdlib provides decode only).
- Quotas / SCRAM-credentials / partition-reassignment admin APIs.
