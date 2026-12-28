import { BunClusterSocket } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { Duration, Effect, Layer, Redacted } from "effect";
import { BloodProbe } from "./entities";

const [pgUrl, shardsStr, countStr, concStr, itemsStr, workerId] = process.argv.slice(2);
const shards = Number(shardsStr ?? "30");
const count = Number(countStr ?? "200");
const concurrency = Number(concStr ?? "16");
const items = Number(itemsStr ?? "2000");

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

const latencies: number[] = new Array(count);

await Effect.runPromise(
  Effect.gen(function* () {
    const client = yield* BloodProbe.client;
    // Brief warmup so TCP connection + ring are ready before timing starts
    yield* client(`w-${workerId}-0`).Echo({ text: "ready", n: 1 });
    const t0 = performance.now();
    yield* Effect.forEach(
      Array.from({ length: count }, (_, i) => i),
      (i) =>
        Effect.suspend(() => {
          const s0 = performance.now();
          return client(`burst-${workerId}-${i % 30}`)
            .ComputeHash({ seed: i + 11, items })
            .pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  latencies[i] = performance.now() - s0;
                }),
              ),
            );
        }),
      { concurrency, discard: true },
    );
    const elapsedMs = performance.now() - t0;
    console.log(JSON.stringify({ elapsedMs, latencies }));
  }).pipe(Effect.provide(clientLayer)),
);
