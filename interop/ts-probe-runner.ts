import { writeFileSync } from "node:fs";
import { BunClusterSocket, BunRuntime } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { Duration, Effect, Layer, Option, PubSub, Redacted, Stream } from "effect";
import { RunnerAddress, Sharding } from "effect/cluster";
import { BloodProbe, ProbeError, TsEcho, computeHashPayload } from "./entities";

function parseArgs() {
  const argv = process.argv.slice(2);
  let host = "127.0.0.1";
  let port = 34431;
  let pgUrl = process.env.DATABASE_URL ?? "";
  let group = "blood";
  let availableGroups = ["blood"];
  let shards = 30;
  let name = "ts-runner";
  let refreshMs = 200;
  let readyFile: string | undefined;
  let disableAdvisory = false;

  for (let i = 0; i < argv.length; i++) {
    const k = argv[i];
    const v = argv[i + 1];
    if (k === "--host" && v) { host = v; i++; }
    else if (k === "--port" && v) { port = Number(v); i++; }
    else if (k === "--pg-url" && v) { pgUrl = v; i++; }
    else if (k === "--group" && v) { group = v; i++; }
    else if (k === "--available-groups" && v) { availableGroups = v.split(","); i++; }
    else if (k === "--shards" && v) { shards = Number(v); i++; }
    else if (k === "--name" && v) { name = v; i++; }
    else if (k === "--refresh-ms" && v) { refreshMs = Number(v); i++; }
    else if (k === "--ready-file" && v) { readyFile = v; i++; }
    else if (k === "--disable-advisory") { disableAdvisory = true; }
  }
  return { host, port, pgUrl, group, availableGroups, shards, name, refreshMs, readyFile, disableAdvisory };
}

const args = parseArgs();

// Shared topic hub & snapshot cache on this TS runner (apples-to-apples with Blood's PubSubHub).
const topicHubs = new Map<string, PubSub.PubSub<string>>();
const topicCounts = new Map<string, number>();
const snapshotCache = new Map<string, string>();
const execCounts = new Map<string, number>();

function getOrCreateTopic(topic: string) {
  let hub = topicHubs.get(topic);
  if (!hub) {
    hub = Effect.runSync(PubSub.unbounded<string>());
    topicHubs.set(topic, hub);
  }
  return hub;
}

const BloodProbeLayer = BloodProbe.toLayer(
  Effect.succeed({
    Echo: ({ payload }) =>
      payload.text === "__fail__"
        ? Effect.fail(new ProbeError({ reason: "requested failure" }))
        : Effect.succeed({
            echoed: payload.text,
            doubled: payload.n * 2,
            runner: args.name,
          }),
    Fail: ({ payload }) => Effect.fail(new ProbeError({ reason: payload.reason })),
    VoidOp: () => Effect.void,
    CountStream: ({ payload }) => {
      if (payload.count < 0) {
        return Stream.fail(new ProbeError({ reason: "negative count" }));
      }
      return Stream.range(0, payload.count - 1).pipe(
        Stream.mapEffect((i) =>
          i > 0 && payload.delayMs > 0
            ? Effect.sleep(Duration.millis(payload.delayMs)).pipe(Effect.as(i))
            : Effect.succeed(i),
        ),
      );
    },
    ComputeHash: ({ payload }) =>
      Effect.succeed(computeHashPayload(payload.seed, payload.items, args.name)),
    SubscribeProjection: ({ payload }) => {
      const cacheKey = `${payload.topic}#${payload.cells}`;
      let snap = snapshotCache.get(cacheKey);
      if (snap === undefined) {
        snap = computeHashPayload(1, payload.cells, args.name).payload;
        snapshotCache.set(cacheKey, snap);
      }
      const hub = getOrCreateTopic(payload.topic);
      return Stream.unwrap(
        Effect.acquireRelease(
          Effect.gen(function* () {
            const sub = yield* PubSub.subscribe(hub);
            topicCounts.set(payload.topic, (topicCounts.get(payload.topic) ?? 0) + 1);
            return sub;
          }),
          () =>
            Effect.sync(() => {
              const cur = topicCounts.get(payload.topic) ?? 0;
              topicCounts.set(payload.topic, Math.max(0, cur - 1));
            }),
        ).pipe(
          Effect.map((sub) =>
            Stream.concat(Stream.make(snap!), Stream.fromSubscription(sub)),
          ),
        ),
      );
    },
    PublishProjection: ({ payload }) =>
      Effect.gen(function* () {
        const hub = topicHubs.get(payload.topic);
        const count = topicCounts.get(payload.topic) ?? 0;
        if (hub && count > 0) {
          yield* PubSub.publish(hub, payload.delta);
        }
        return { delivered: count, runner: args.name };
      }),
    PersistedEcho: ({ address, payload }) => {
      if (payload.text === "__fail__") {
        return Effect.fail(new ProbeError({ reason: "persisted failure" }));
      }
      const next = (execCounts.get(address.entityId) ?? 0) + 1;
      execCounts.set(address.entityId, next);
      return Effect.succeed({
        echoed: payload.text,
        doubled: payload.n * 2,
        executions: next,
        runner: args.name,
      });
    },
  }),
);

const TsEchoLayer = TsEcho.toLayer(
  Effect.succeed({
    Ping: ({ payload }) =>
      Effect.succeed({ reply: `ts:${payload.msg}`, runner: args.name }),
  }),
);

const PgLayer = PgClient.layer({
  url: Redacted.make(args.pgUrl),
  maxConnections: 6,
});

const ShardingLayer = BunClusterSocket.layer({
  storage: "sql",
  shardingConfig: {
    runnerAddress: Option.some(RunnerAddress.make(args.host, args.port)),
    runnerListenAddress: Option.some(RunnerAddress.make(args.host, args.port)),
    shardsPerGroup: args.shards,
    availableShardGroups: args.availableGroups,
    assignedShardGroups: [args.group],
    refreshAssignmentsInterval: Duration.millis(args.refreshMs),
    shardLockRefreshInterval: Duration.seconds(5),
    shardLockDisableAdvisory: args.disableAdvisory,
    entityMessagePollInterval: Duration.millis(150),
    entityReplyPollInterval: Duration.millis(50),
  },
}).pipe(Layer.provide(PgLayer));

const EntitiesLayer =
  args.group === "default"
    ? TsEchoLayer.pipe(Layer.provideMerge(ShardingLayer))
    : BloodProbeLayer.pipe(Layer.provideMerge(ShardingLayer));

const program = Effect.gen(function* () {
  const sharding = yield* Sharding.Sharding;
  yield* Effect.sleep(Duration.millis(100));
  const active = yield* sharding.activeEntityCount;
  const info = JSON.stringify({
    host: args.host,
    port: args.port,
    name: args.name,
    group: args.group,
    shards: args.shards,
    active,
  });
  if (args.readyFile) {
    writeFileSync(args.readyFile, info + "\n");
  }
  console.log(info);
  yield* Effect.never;
}).pipe(Effect.provide(EntitiesLayer));

BunRuntime.runMain(program);
