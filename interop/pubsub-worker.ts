import { BunClusterSocket } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { Duration, Effect, Fiber, Layer, Redacted, Stream } from "effect";
import { BloodProbe } from "./entities";

const [pgUrl, shardsStr, topic, viewersStr, deltasStr, cellsStr, workerId] = process.argv.slice(2);
const shards = Number(shardsStr ?? "300");
const viewers = Number(viewersStr ?? "500");
const deltas = Number(deltasStr ?? "10");
const cells = Number(cellsStr ?? "200");

const clientLayer = BunClusterSocket.layer({
  clientOnly: true,
  storage: "sql",
  shardingConfig: {
    shardsPerGroup: shards,
    availableShardGroups: ["blood"],
    refreshAssignmentsInterval: Duration.millis(150),
    sendRetryInterval: Duration.millis(25),
  },
}).pipe(Layer.provide(PgClient.layer({ url: Redacted.make(pgUrl!), maxConnections: 2 })));

await Effect.runPromise(
  Effect.gen(function* () {
    const client = yield* BloodProbe.client;
    // Warm connection + shard ring before subscribing
    yield* client(`ps-w-${workerId}`).Echo({ text: "ready", n: 1 });

    let initialReady = 0;
    const seenInit = new Uint8Array(viewers);
    const t0 = performance.now();
    const fibers = yield* Effect.forEach(
      Array.from({ length: viewers }, (_, v) => v),
      (v) =>
        client(`ps-${workerId}-${v}`)
          .SubscribeProjection({ topic: topic!, cells })
          .pipe(
            Stream.take(1 + deltas),
            Stream.runForEach(() =>
              Effect.sync(() => {
                if (seenInit[v] === 0) {
                  seenInit[v] = 1;
                  initialReady++;
                }
              }),
            ),
            Effect.forkChild,
          ),
    );

    while (initialReady < viewers) {
      yield* Effect.sleep(Duration.millis(2));
    }
    const subscribeMs = performance.now() - t0;
    // Signal parent that all `viewers` on this client process hold live streams + initial snapshot
    process.stdout.write(`READY ${subscribeMs.toFixed(2)}\n`);

    yield* Fiber.joinAll(fibers);
    const totalMs = performance.now() - t0;
    process.stdout.write(`DONE ${JSON.stringify({ subscribeMs, totalMs })}\n`);
  }).pipe(Effect.provide(clientLayer)),
);
