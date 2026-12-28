# blood-clusters

[![CI (Linux)](https://github.com/vitalizecare/blood-clusters/actions/workflows/ci.yml/badge.svg)](https://github.com/vitalizecare/blood-clusters/actions/workflows/ci.yml)

https://github.com/user-attachments/assets/1d1ab4d9-20b8-458f-873d-c8d556ffb5a2


> [!CAUTION]
> **Not ready for production use.**
> [Blood](https://github.com/anomalyco/blood) (`0.0.24`) is early pre-alpha and its cryptography and TLS stack (`std.crypto`, `pkg/tls`) are **unaudited and uncertified**. Do not deploy `blood-clusters` in production until Blood's cryptography is formally audited/certified (or terminate all external TLS outside Blood in a vetted proxy/sidecar).

Native [Blood](https://github.com/anomalyco/blood) runtime for [Effect Cluster](https://effect.website) (`4.2.1`).

A `blood-clusters` runner joins an existing TypeScript Effect Cluster over the exact same PostgreSQL tables (`cluster_runners`, `cluster_locks`, `cluster_messages`, `cluster_replies`) and raw TCP `SchemaBinary` wire protocol — **zero TypeScript config changes** required. An unmodified `BunClusterSocket` or `NodeClusterSocket` TypeScript client discovers Blood runners from Postgres, hashes entity IDs onto the same consistent ring, and routes volatile RPCs, `@ClusterSchema.Persisted` durable RPCs, typed errors, pull streams, non-blocking pub/sub projection streams, and OpenTelemetry traces straight to native Blood code.

```text
  Unmodified TS Effect 4.2.1 Client / Runners (BunClusterSocket)
      │                                           │
      │  TCP SchemaBinary (0x21 fingerprinted)    │  PostgreSQL (shared DDL)
      │  Unary · Streams · Ack · Interrupt · OTel │  cluster_runners · cluster_locks
      ▼                                           │  cluster_messages · cluster_replies
┌─────────────────────────────────────────────┐   │
│  blood-clusters (3 MB native bin, ~7 MB)    │◄──┘
│  ├─ server.blood    kqueue/epoll TCP reactor│
│  ├─ pubsub.blood    0-thread conflating hub │──► OTel Collector (:4318 OTLP HTTP)
│  ├─ sharding.blood  1-RTT shard leases      │──► /api/admin/{healthz,readyz,metrics}
│  └─ message_storage 1-RTT CTE PG pool       │
└─────────────────────────────────────────────┘
```

## Live Polyglot Benchmark (TS Effect 4.2.1 vs Blood 0.0.24)

Measured over **3 alternating rounds** against an ephemeral local PostgreSQL instance (`interop/run-bench.ts`), driven by unmodified TypeScript Effect 4.2.1 `BunClusterSocket` clients over localhost TCP (`SchemaBinary`, **300 shards** — Effect Cluster's default, `refreshAssignmentsInterval: 150 ms`):

| Metric | TS `BunClusterSocket` (Effect 4.2.1) | Native `blood-clusters` (Blood 0.0.24) | Delta |
| --- | ---: | ---: | ---: |
| Cold start to `READY` (PG + 300 shards) | 242 ms | **55 ms** | **4.4× faster** |
| Idle runner RSS (300 shards) | 91.5 MB | **7.3 MB** | **12.6× smaller** |
| Peak runner RSS (burst + 2,000 live streams) | 366.2 MB | **28.7 MB** | **12.8× smaller** |
| Unary `Echo` (1 TS client, c=32) | 22,221 req/s | **30,586 req/s** | **1.38×** |
| `ComputeHash` 500-row JSON (1 TS client, c=32) | 12,672 req/s | **18,720 req/s** | **1.48×** |
| `ComputeHash` 2,000-row JSON (**4 TS callers → 1 runner**) | 7,939 req/s (p99 13.25 ms) | **25,689 req/s (p99 5.81 ms)** | **3.24× req/s · 2.28× p99** |
| Reactor Pub/Sub **2,000 live streams** (4 × 500 + 10 deltas) | 585 ms fan-out · 366.2 MB RSS | **305 ms fan-out · 28.7 MB RSS** | **1.92× faster · 12.8× less RAM** |
| Reactor Pub/Sub **5,000 live streams** (5 × 1,000 + 5 deltas) | 829 ms fan-out · 664.8 MB RSS | **342 ms fan-out · 64.9 MB RSS** | **2.42× faster · 10.2× less RAM** |
| `@ClusterSchema.Persisted` durable RPCs (c=16, Postgres) | 468 req/s (p50 7.90 ms) | **993 req/s (p50 1.33 ms)** | **2.12× req/s · 5.94× p50** |
| Pull `CountStream` (8 concurrent streams × 100 `Ack` chunks) | 12,595 ch/s | **15,036 ch/s** | **1.19×** |
| `SIGTERM` **300-shard** rolling handoff | 997 ms | **141 ms** | **7.08× faster** |
| Live async OTel OTLP HTTP export (2,036 spans) | — | **4.0% delta** | 22,791 vs 23,746 req/s |

## Upstreamed Back to Effect

Building this port surfaced several shard-rotation and Postgres round-trip bottlenecks that also apply directly to TypeScript Effect Cluster. We opened upstream PRs on `Effect-TS/effect` to bring those improvements back:

- [Effect-TS/effect#12488](https://github.com/Effect-TS/effect/pull/12488) — Keep cluster shard shutdown independent of unrelated resident entities
- [Effect-TS/effect#12489](https://github.com/Effect-TS/effect/pull/12489) — Speed up cluster shard handoff on rotation and lock waits
- [Effect-TS/effect#12490](https://github.com/Effect-TS/effect/pull/12490) — Batch PostgreSQL table-lease shard acquire and release in `SqlRunnerStorage`
- [Effect-TS/effect#12497](https://github.com/Effect-TS/effect/pull/12497) — Collapse PostgreSQL `SqlMessageStorage.saveReply` into a single prepared CTE

## Highlights

- **100% Effect 4.2.1 `SchemaBinary` wire compatibility** (`schema_binary.blood`, `protocol.blood`):
  - Fingerprinted outer `RpcMessage.EncodedSchema` (`0x21 a71fbf488612ff6b`, all 9 positional variants: `Ack`, `Exit`, `Defect`, `Ping`, `Eof`, `Chunk`, `Pong`, `Request`, `Interrupt`).
  - Default-mode (`0x20`) FNV-1a-sorted inner payloads, `Runners.Rpcs` (`Ping`, `Effect`, `Stream`, `Notify`, `Envelope`), `Reply.WithExit`, `Reply.Chunk`, and `ClusterError`.
  - Verified byte-for-byte against recorded Effect 4.1.2 / 4.2.1 golden frames and live `BunClusterSocket` clients & runners.
- **Zero-thread Reactor Pub/Sub Hub** (`pubsub.blood`):
  - `EntityDispatch.open_stream` returns `StreamMode.Subscribe { topic, initial_elements, inline_elements, latest_only }` to attach streaming viewers directly to the single `kqueue`/`epoll` reactor — **0 worker threads held per open viewer**.
  - Ref-counted shared payload buffers with optional `latest_only` conflation, per-subscriber `RpcMessage.Ack` backpressure, instant cleanup on `Interrupt`/disconnect, and automatic shard-handoff teardown.
- **PostgreSQL `SqlMessageStorage` Durability** (`message_storage.blood`):
  - Exact Effect 4.2.1 `cluster_messages` + `cluster_replies` schema & indexes (migrations `0001`–`0006`).
  - Supports `@ClusterSchema.Persisted` RPCs: `PrimaryKey` deduplication (`message_id`, plaintext `<= 255` bytes else SHA-256 hex), live TCP fast-path + 1-RTT CTE JSON `WithExit` reply persistence over a connection pool, crash-recovery polling (`FOR UPDATE SKIP LOCKED`), and `reset_shards` on graceful shutdown.
- **Non-blocking OpenTelemetry OTLP Tracing** (`tracing.blood`):
  - Bridges incoming Effect Cluster `traceId` / `spanId` / `sampled` wire fields into `pkg/otel` `Server` child spans (`rpc.system = "effect-cluster"`, `rpc.service`, `rpc.method`, `effect.entity_id`, `effect.shard_id`).
  - Dedicated background `otel_tracer_run_exporter` task over `otel.SharedBatchProcessor` so RPC workers and shard-lease maintenance never block on OTLP HTTP I/O, with periodic + `SIGTERM` drain.
  - Full standard OTel env-var support (`otel_config_from_env`): `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` (auto-normalized to `/v1/traces`), `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf` or `http/json`), `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `POD_NAME` (`k8s.pod.name`), `OTEL_TRACES_SAMPLER`, and `OTEL_TRACES_EXPORTER=none`; defaults to zero-cost `ClusterTracer.Null` when disabled.
- **PostgreSQL `RunnerStorage` & Fast Rolling Deploys** (`runner_storage.blood`, `sharding.blood`, `hash_ring.blood`, `snowflake.blood`):
  - 1-RTT batched `INSERT ... ORDER BY shard_id COLLATE "C" ... RETURNING shard_id` lease acquisition & ordered `FOR UPDATE` release.
  - Shard-indexed entity shutdown, per-shard lock waiters, rate-limited early assignment refresh, and demand-driven pickup.
- **Linux (`epoll`) + Kubernetes Probes & Packaging** (`admin.blood`, `server.blood`, `Dockerfile`):
  - Single-`Poll` `kqueue`/`epoll` TCP reactor with split unary/control and pull-stream worker pools.
  - Lightweight HTTP/1.1 admin server on `CLUSTER_ADMIN_PORT` serving `/api/admin/healthz`, `/api/admin/readyz` (`503` → `200` once shards are acquired), and `/api/admin/metrics` (Prometheus exposition for sharding + OTel export counters).
  - Supports `POD_IP`, `CLUSTER_RUNNER_HOST`, `CLUSTER_BIND_HOST`, `CLUSTER_RUNNER_PORT`, `CLUSTER_SLOT` / `CLUSTER_TABLE_PREFIX`, and `CLUSTER_DATABASE_DIRECT_URL` / `CLUSTER_DATABASE_URL`.
  - Multi-arch (`linux/arm64` + `linux/amd64`) `Dockerfile` + GitHub Actions Linux CI. Compiles to a **~3 MB** native binary.

## Status & Caveats

- **Experimental**: Blood (`0.0.24`) is pre-alpha with no backward-compatibility guarantees before 1.0.
- **TLS / Cryptography**: Blood's pure-Blood `std.crypto` and `pkg/tls` are unaudited (per Blood's own release notes). Cluster pod-to-pod RPC (`BunClusterSocket`) and node-local OTel (`http://<node>:4318`) run plaintext inside the private cluster network; for TLS-verified connections to managed PostgreSQL (`sslmode=verify-full`), terminate TLS in a localhost PgBouncer or Envoy sidecar (BoringSSL/OpenSSL) and have the Blood container connect over `127.0.0.1` loopback.
- **Protocol target**: Tested against Effect Cluster `4.2.1` (and `4.1.2` recorded frames).

## Module Layout

| File | Responsibility |
| --- | --- |
| `hash_ring.blood` | Consistent hash ring & entity-to-shard mapping matching Effect 4.2.1 |
| `snowflake.blood` | 64-bit Snowflake generator (2025-01-01 epoch, 10-bit machine ID, 12-bit sequence) |
| `schema_binary.blood` | `BinaryWriter`, `BinaryReader`, streaming `FrameParser`, fingerprinted `RpcMessage` codec |
| `protocol.blood` | `ShardId`, `Runner`, `EntityAddress`, `Envelope`, `Reply`, `ClusterError`, `Runners.Rpcs` |
| `runner_storage.blood` | `RunnerStorage` service + `MemoryRunnerStorage` + PostgreSQL `PgRunnerStorage` (`pkg/pg`) |
| `message_storage.blood` | `MessageStorage` service + `MemoryMessageStorage` + PostgreSQL `PgMessageStorage` (`cluster_messages` / `cluster_replies`) |
| `pubsub.blood` | Zero-thread reactor `PubSubHub` + `PubSub` service for non-blocking projection streaming |
| `tracing.blood` | `ClusterTracer` service + non-blocking `OtelClusterTracer` (`SharedBatchProcessor` + background OTLP exporter) + `MemoryClusterTracer` |
| `admin.blood` | Lightweight HTTP/1.1 K8s probe & Prometheus metrics server (`/api/admin/healthz`, `/api/admin/readyz`, `/api/admin/metrics`) |
| `sharding.blood` | `Sharding` runtime, `EntityDispatch`, `StreamReplySink`, persisted polling, shard-indexed shutdown & handoff |
| `server.blood` | Single-`Poll` TCP `RunnerServer`, split worker pools, and outbound `RunnerClient` (with traced RPC helpers) |
| `probe_runner.blood` | Executable polyglot `BloodProbe` runner (`blood_cluster.probe.main`) with K8s env & probe wiring |
| `Dockerfile` | Multi-arch (`linux/arm64` + `linux/amd64`) production container image |
| `interop/` | Live TypeScript Effect 4.2.1 ↔ Blood Postgres interop suite & head-to-head benchmark harness |

## Quickstart

### Prerequisites

- [Blood](https://github.com/anomalyco/blood) `0.0.24+` (`blood --version`) + Clang 16+ / LLD on Linux
- Bun `1.2+` and PostgreSQL (`initdb`, `pg_ctl`, `createdb`) for the live TS interop & benchmark suite
- Docker (optional) for full Linux container verification

### Check, test, and build the native runner

```bash
blood pkg fetch
blood check --all-errors
blood test
mkdir -p target
blood build blood_cluster.probe.main --release --opt 3 --lto thin -o target/blood-probe-runner
```

### Run the 6-part live TS Effect 4.2.1 ↔ Blood interop suite

Spins up an ephemeral local PostgreSQL instance + local HTTP OTLP collector and verifies:
1. K8s admin probes (`/api/admin/healthz`, `/api/admin/readyz`, `/api/admin/metrics`) and unmodified TS `BunClusterSocket` client → Blood runner (`Echo`, typed `ProbeError`, `VoidOp`, `CountStream` + `Ack`, mid-stream `Stream.take(3)` `Interrupt`, `ComputeHash`).
2. Live async OpenTelemetry OTLP trace propagation (`TS traceId` → Blood child span → OTLP HTTP collector, JSON & Protobuf, with standard `OTEL_*` env-var normalization).
3. Non-blocking reactor Pub/Sub (`100` concurrent live TS streaming viewers, 0 threads held, snapshot + 5 live deltas + clean teardown).
4. `@ClusterSchema.Persisted` durable RPCs (`cluster_messages` + `cluster_replies`), `PrimaryKey` deduplication, and typed persisted errors.
5. Crash recovery: persisted RPC enqueued with 0 Blood runners online → fresh Blood runner boots, claims row from Postgres, and resolves waiting TS caller.
6. Polyglot coexistence (`"default"` TS + `"blood"` Blood) & bidirectional TS ↔ Blood shared-group shard handoff.

```bash
cd interop
bun install
bun run interop
```

### Run the full Linux verification & build the production Docker image

```bash
./scripts/test-linux.sh
```

### Run the full head-to-head TS vs Blood benchmark

```bash
cd interop
bun run bench
```

## License

MIT — see [LICENSE](LICENSE).
