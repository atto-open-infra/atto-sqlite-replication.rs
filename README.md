# atto-sqlite-replication.rs

Incremental SQLite replication for language-native durable actors and self-hosted Atto infrastructure. This README describes planned contracts, not implemented capabilities.

## Scope

Versioned LTX or equivalent documented change format, consistent snapshots, ordered transaction boundaries, checksums, replay and compaction. Integrate with atto-storage-sqlite.rs and abstract atto-storage.rs capabilities; never depend on a particular cloud provider. Fence stale writers at commit, reject gaps and corrupt history, define acknowledgement and recovery guarantees for local, peer and bucket profiles. Test crash points, duplicate replay, migration and restore.

## Language-native durable computing and self-hosting

Implement public Atto standard-library contracts defined in atto-spec. Stable typed actor identities, per-actor SQLite and explicit durability profiles enable local-first execution and distributed sharding, fenced migration and recovery. No mandatory Kubernetes, OCI, cloud provider or external collector. Public components must not depend on private infrastructure. Integrate into a single binary where applicable.

## Implementation and telemetry gates

Rust first, progressively adopt Atto. Full AOT, zero-GC capable deterministic reclamation, no interpreter fallback; JIT only for optimization and instrumentation. Python is blacklisted in source, tests, scripts, benchmarks, build and CI; enforce automatically. Pin dependencies, least privilege, AI provenance and executable negative tests. Use atto-telemetry.rs for bounded OpenTelemetry, W3C context, tenant isolation, redaction and optional OTLP; exporter failure cannot compromise correctness. Qualify resource bounds, cancellation, single/multithread parity and declared failure tolerance before release.
