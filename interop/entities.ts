import { PrimaryKey, Schema } from "effect";
import { ClusterSchema, Entity } from "effect/cluster";
import { Rpc } from "effect/rpc";

export class ProbeError extends Schema.TaggedError<ProbeError>()("ProbeError", {
  reason: Schema.String,
}) {}

export const EchoRpc = Rpc.make("Echo", {
  payload: { text: Schema.String, n: Schema.Int },
  success: Schema.Struct({
    echoed: Schema.String,
    doubled: Schema.Int,
    runner: Schema.String,
  }),
  error: ProbeError,
});

export const FailRpc = Rpc.make("Fail", {
  payload: { reason: Schema.String },
  success: Schema.Void,
  error: ProbeError,
});

export const VoidOpRpc = Rpc.make("VoidOp", {
  payload: { key: Schema.String },
  success: Schema.Void,
});

export const CountStreamRpc = Rpc.make("CountStream", {
  payload: { count: Schema.Int, delayMs: Schema.Int },
  success: Schema.Int,
  error: ProbeError,
  stream: true,
});

export const ComputeHashRpc = Rpc.make("ComputeHash", {
  payload: { seed: Schema.Int, items: Schema.Int },
  success: Schema.Struct({
    checksum: Schema.Int,
    payload: Schema.String,
    runner: Schema.String,
  }),
  error: ProbeError,
});

/**
 * Non-blocking reactor Pub/Sub streaming RPC: subscribes to `topic` (receiving an initial
 * `cells`-sized JSON snapshot immediately, then live deltas via `PublishProjection`).
 * Holds 0 worker threads per open viewer on Blood's kqueue/epoll reactor.
 */
export const SubscribeProjectionRpc = Rpc.make("SubscribeProjection", {
  payload: { topic: Schema.String, cells: Schema.Int },
  success: Schema.String,
  error: ProbeError,
  stream: true,
});

export const PublishProjectionRpc = Rpc.make("PublishProjection", {
  payload: { topic: Schema.String, delta: Schema.String },
  success: Schema.Struct({
    delivered: Schema.Int,
    runner: Schema.String,
  }),
  error: ProbeError,
});

export class PersistedEchoPayload extends Schema.Class<PersistedEchoPayload>(
  "PersistedEchoPayload",
)({
  text: Schema.String,
  n: Schema.Int,
  idempotencyKey: Schema.String,
}) {
  [PrimaryKey.symbol]() {
    return this.idempotencyKey;
  }
}

/**
 * `@ClusterSchema.Persisted` durable RPC backed by PostgreSQL `cluster_messages` + `cluster_replies`.
 * Deduplicates by `idempotencyKey` and survives runner crashes/restarts.
 */
export const PersistedEchoRpc = Rpc.make("PersistedEcho", {
  payload: PersistedEchoPayload,
  success: Schema.Struct({
    echoed: Schema.String,
    doubled: Schema.Int,
    executions: Schema.Int,
    runner: Schema.String,
  }),
  error: ProbeError,
}).annotate(ClusterSchema.Persisted, true);

/**
 * Polyglot entity hosted by either the native Blood `blood-probe-runner`
 * or the TypeScript `ts-probe-runner` on the `"blood"` shard group.
 * Both speak Effect Cluster 4.2.1's exact `SchemaBinary` TCP protocol and SQL tables.
 */
export const BloodProbe = Entity.make("BloodProbe", [
  EchoRpc,
  FailRpc,
  VoidOpRpc,
  CountStreamRpc,
  ComputeHashRpc,
  SubscribeProjectionRpc,
  PublishProjectionRpc,
  PersistedEchoRpc,
]).annotate(ClusterSchema.ShardGroup, () => "blood");

/**
 * TypeScript-only entity on the `"default"` shard group, used to prove
 * a single unmodified Effect Cluster client talks to TS runners (`"default"`)
 * and Blood runners (`"blood"`) sharing the same PostgreSQL cluster tables.
 */
export const TsEcho = Entity.make("TsEcho", [
  Rpc.make("Ping", {
    payload: { msg: Schema.String },
    success: Schema.Struct({ reply: Schema.String, runner: Schema.String }),
  }),
]);

/** Identical deterministic compute + JSON serialization formula implemented in `probe_runner.blood`. */
export function computeHashPayload(seed: number, items: number, runner: string) {
  const n = items < 0 ? 0 : items;
  let acc = seed;
  const cells: Array<{ i: number; v: number; open: number }> = [];
  for (let i = 0; i < n; i++) {
    const val = (seed + i * 31) % 10007;
    acc = (acc * 33 + val + i) % 1_000_000_007;
    cells.push({ i, v: val, open: val % 7 });
  }
  return {
    checksum: acc,
    payload: JSON.stringify({ seed, cells }),
    runner,
  };
}
