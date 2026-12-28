import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { BunClusterSocket } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { Duration, Effect, Fiber, Layer, Redacted, Stream, Tracer } from "effect";
import { BloodProbe, PersistedEchoPayload } from "./entities";
import {
  pickFreePort,
  spawnBloodRunner,
  spawnTsRunner,
  startEphemeralPg,
  type SpawnedRunner,
} from "./pg-harness";

function makeClientLayer(pgUrl: string, shards: number) {
  const PgLayer = PgClient.layer({
    url: Redacted.make(pgUrl),
    maxConnections: 6,
  });
  return BunClusterSocket.layer({
    clientOnly: true,
    storage: "sql",
    shardingConfig: {
      shardsPerGroup: shards,
      availableShardGroups: ["blood"],
      refreshAssignmentsInterval: Duration.millis(150),
      sendRetryInterval: Duration.millis(25),
      entityReplyPollInterval: Duration.millis(40),
    },
  }).pipe(Layer.provide(PgLayer));
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor(sorted.length * p));
  return sorted[idx]!;
}

interface BenchScenarioResult {
  readonly rps: number;
  readonly totalMs: number;
  readonly p50Ms: number;
  readonly p95Ms: number;
  readonly p99Ms: number;
  readonly peakRssMb: number;
}

interface PubSubBenchResult {
  readonly viewers: number;
  readonly deltas: number;
  readonly subscribeBurstMs: number;
  readonly fanoutMs: number;
  readonly totalMs: number;
  readonly framesPerSec: number;
  readonly peakRssMb: number;
}

interface RunnerBenchResult {
  readonly kind: "ts" | "blood";
  readonly coldStartMs: number;
  readonly idleRssMb: number;
  readonly echoC32: BenchScenarioResult;
  readonly compute500C32: BenchScenarioResult;
  readonly compute2000C16: BenchScenarioResult;
  readonly burst4Pods2000: BenchScenarioResult;
  readonly pubsub250x10: PubSubBenchResult;
  readonly persisted100C16: BenchScenarioResult;
  readonly stream8x100: {
    readonly chunksPerSec: number;
    readonly totalMs: number;
    readonly peakRssMb: number;
  };
  readonly handoffMs: number;
  readonly shutdownExitMs: number;
}

async function benchWorkload<A>(
  runner: SpawnedRunner,
  total: number,
  concurrency: number,
  runOne: (i: number) => Effect.Effect<A, any, any>,
  clientLayer: Layer.Layer<any, any, never>,
): Promise<BenchScenarioResult> {
  const latencies: number[] = new Array(total);
  let peakRss = runner.rssMb();

  const sampler = setInterval(() => {
    const r = runner.rssMb();
    if (r > peakRss) peakRss = r;
  }, 40);

  const t0 = performance.now();
  try {
    await Effect.runPromise(
      Effect.forEach(
        Array.from({ length: total }, (_, i) => i),
        (i) =>
          Effect.suspend(() => {
            const s0 = performance.now();
            return runOne(i).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  latencies[i] = performance.now() - s0;
                }),
              ),
            );
          }),
        { concurrency, discard: true },
      ).pipe(Effect.provide(clientLayer)),
    );
  } finally {
    clearInterval(sampler);
  }

  const totalMs = performance.now() - t0;
  peakRss = Math.max(peakRss, runner.rssMb());
  latencies.sort((a, b) => a - b);

  return {
    rps: (total / totalMs) * 1000,
    totalMs,
    p50Ms: percentile(latencies, 0.5),
    p95Ms: percentile(latencies, 0.95),
    p99Ms: percentile(latencies, 0.99),
    peakRssMb: peakRss,
  };
}

const WORKER_SCRIPT = resolve(import.meta.dir, "./bench-worker.ts");
const PUBSUB_WORKER_SCRIPT = resolve(import.meta.dir, "./pubsub-worker.ts");

async function benchMultiPodBurst(
  runner: SpawnedRunner,
  pgUrl: string,
  shards: number,
  pods: number,
  perPodCount: number,
  perPodConc: number,
  items: number,
): Promise<BenchScenarioResult> {
  let peakRss = runner.rssMb();
  const sampler = setInterval(() => {
    const r = runner.rssMb();
    if (r > peakRss) peakRss = r;
  }, 40);

  const runWorker = (id: number) =>
    new Promise<{ elapsedMs: number; latencies: number[] }>((res, rej) => {
      const child = spawn(
        "bun",
        [
          "run",
          WORKER_SCRIPT,
          pgUrl,
          String(shards),
          String(perPodCount),
          String(perPodConc),
          String(items),
          String(id),
        ],
        { cwd: import.meta.dir, stdio: ["ignore", "pipe", "pipe"] },
      );
      let out = "";
      let err = "";
      child.stdout.on("data", (d) => (out += d.toString()));
      child.stderr.on("data", (d) => (err += d.toString()));
      child.once("exit", (code) => {
        if (code !== 0) return rej(new Error(`bench-worker ${id} failed (${code}): ${err}`));
        try {
          const line = out.trim().split("\n").pop()!;
          res(JSON.parse(line));
        } catch {
          rej(new Error(`bench-worker ${id} bad output: ${out} / ${err}`));
        }
      });
    });

  try {
    const results = await Promise.all(Array.from({ length: pods }, (_, i) => runWorker(i)));
    const maxElapsed = Math.max(...results.map((r) => r.elapsedMs));
    const allLatencies = results.flatMap((r) => r.latencies).sort((a, b) => a - b);
    const total = pods * perPodCount;
    peakRss = Math.max(peakRss, runner.rssMb());
    return {
      rps: (total / maxElapsed) * 1000,
      totalMs: maxElapsed,
      p50Ms: percentile(allLatencies, 0.5),
      p95Ms: percentile(allLatencies, 0.95),
      p99Ms: percentile(allLatencies, 0.99),
      peakRssMb: peakRss,
    };
  } finally {
    clearInterval(sampler);
  }
}

async function benchPubSubFanoutMultiClient(
  runner: SpawnedRunner,
  pgUrl: string,
  shards: number,
  clientLayer: Layer.Layer<any, any, never>,
  clients: number,
  viewersPerClient: number,
  deltas: number,
  cells: number,
): Promise<PubSubBenchResult> {
  const viewers = clients * viewersPerClient;
  let peakRss = runner.rssMb();
  const sampler = setInterval(() => {
    const r = runner.rssMb();
    if (r > peakRss) peakRss = r;
  }, 40);

  const topic = `bench-unit-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
  const deltaPayload = JSON.stringify({
    kind: "delta",
    cells: Array.from({ length: 12 }, (_, i) => ({ i, open: i % 3, filled: 4 })),
  });

  const children: Array<ReturnType<typeof spawn>> = [];
  try {
    const t0 = performance.now();
    const readyPromises: Array<Promise<number>> = [];
    const donePromises: Array<Promise<{ subscribeMs: number; totalMs: number }>> = [];

    for (let id = 0; id < clients; id++) {
      let resolveReady!: (ms: number) => void;
      let rejectReady!: (err: Error) => void;
      readyPromises.push(
        new Promise((res, rej) => {
          resolveReady = res;
          rejectReady = rej;
        }),
      );
      let resolveDone!: (r: { subscribeMs: number; totalMs: number }) => void;
      let rejectDone!: (err: Error) => void;
      donePromises.push(
        new Promise((res, rej) => {
          resolveDone = res;
          rejectDone = rej;
        }),
      );

      const child = spawn(
        "bun",
        [
          "run",
          PUBSUB_WORKER_SCRIPT,
          pgUrl,
          String(shards),
          topic,
          String(viewersPerClient),
          String(deltas),
          String(cells),
          String(id),
        ],
        { cwd: import.meta.dir, stdio: ["ignore", "pipe", "pipe"] },
      );
      children.push(child);

      let buf = "";
      let err = "";
      let signaledReady = false;
      let signaledDone = false;
      child.stdout.on("data", (d) => {
        buf += d.toString();
        const lines = buf.split("\n");
        buf = lines.pop() ?? "";
        for (const line of lines) {
          const trimmed = line.trim();
          if (trimmed.startsWith("READY ") && !signaledReady) {
            signaledReady = true;
            resolveReady(Number(trimmed.slice(6)));
          } else if (trimmed.startsWith("DONE ") && !signaledDone) {
            signaledDone = true;
            resolveDone(JSON.parse(trimmed.slice(5)));
          }
        }
      });
      child.stderr.on("data", (d) => (err += d.toString()));
      child.once("exit", (code) => {
        if (!signaledReady) rejectReady(new Error(`pubsub-worker ${id} exited (${code}) before READY: ${err}`));
        if (!signaledDone) rejectDone(new Error(`pubsub-worker ${id} exited (${code}) before DONE: ${err}`));
      });
    }

    const subTimes = await Promise.all(readyPromises);
    const subscribeBurstMs = Math.max(...subTimes);

    const tFan0 = performance.now();
    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* BloodProbe.client;
        for (let d = 0; d < deltas; d++) {
          yield* client("ps-pub").PublishProjection({ topic, delta: deltaPayload });
        }
      }).pipe(Effect.provide(clientLayer)),
    );

    await Promise.all(donePromises);
    const fanoutMs = performance.now() - tFan0;
    const totalMs = performance.now() - t0;
    peakRss = Math.max(peakRss, runner.rssMb());
    const totalFrames = viewers * (1 + deltas);
    return {
      viewers,
      deltas,
      subscribeBurstMs,
      fanoutMs,
      totalMs,
      framesPerSec: (totalFrames / totalMs) * 1000,
      peakRssMb: peakRss,
    };
  } finally {
    clearInterval(sampler);
    for (const c of children) {
      if (c.exitCode === null) c.kill("SIGKILL");
    }
  }
}

async function benchmarkOne(kind: "ts" | "blood"): Promise<RunnerBenchResult> {
  const pg = await startEphemeralPg();
  const runners: SpawnedRunner[] = [];
  const shards = 300;

  try {
    const tBoot0 = performance.now();
    const r1 =
      kind === "blood"
        ? await spawnBloodRunner({
            pgUrl: pg.url,
            name: `${kind}-1`,
            group: "blood",
            shards,
            refreshMs: 150,
          })
        : await spawnTsRunner({
            pgUrl: pg.url,
            name: `${kind}-1`,
            group: "blood",
            availableGroups: ["blood"],
            shards,
            refreshMs: 150,
            disableAdvisory: true,
          });
    const coldStartMs = performance.now() - tBoot0;
    runners.push(r1);
    const idleRssMb = r1.rssMb();

    const clientLayer = makeClientLayer(pg.url, shards);

    // Warmup both client & runner JIT / TCP / Postgres prepared statements
    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* BloodProbe.client;
        yield* Effect.forEach(
          Array.from({ length: 120 }, (_, i) => i),
          (i) => client(`warm-${i % 30}`).Echo({ text: "warmup", n: i }),
          { concurrency: 16, discard: true },
        );
        yield* Effect.forEach(
          Array.from({ length: 20 }, (_, i) => i),
          (i) => client(`warm-${i % 30}`).ComputeHash({ seed: i, items: 200 }),
          { concurrency: 8, discard: true },
        );
        yield* client("warm-p").PersistedEcho(
          new PersistedEchoPayload({ text: "warm", n: 1, idempotencyKey: `warm-${kind}` }),
        );
      }).pipe(Effect.provide(clientLayer)),
    );

    // 1. Unary Echo (3,000 reqs @ c=32)
    const echoC32 = await benchWorkload(
      r1,
      3000,
      32,
      (i) =>
        Effect.flatMap(BloodProbe.client, (c) =>
          c(`ent-${i % 60}`).Echo({ text: "hello-cluster", n: i }),
        ),
      clientLayer,
    );

    // 2. ComputeHash 500 cells (1,500 reqs @ c=32)
    const compute500C32 = await benchWorkload(
      r1,
      1500,
      32,
      (i) =>
        Effect.flatMap(BloodProbe.client, (c) =>
          c(`ent-${i % 60}`).ComputeHash({ seed: i + 1, items: 500 }),
        ),
      clientLayer,
    );

    // 3. ComputeHash 2,000 cells (1-pod, 400 reqs @ c=16)
    const compute2000C16 = await benchWorkload(
      r1,
      400,
      16,
      (i) =>
        Effect.flatMap(BloodProbe.client, (c) =>
          c(`proj-${i % 30}`).ComputeHash({ seed: i + 7, items: 2000 }),
        ),
      clientLayer,
    );

    // 4. 4-Pod Fan-In Burst (4 parallel TS api-server pods -> 1 runner, 4 x 250 = 1,000 reqs)
    const burst4Pods2000 = await benchMultiPodBurst(r1, pg.url, shards, 4, 250, 16, 2000);

    // 5. Non-blocking Pub/Sub Surge: 2,000 simultaneous live streaming viewers (4 TS client pods x 500) + 10 live deltas
    const pubsub250x10 = await benchPubSubFanoutMultiClient(r1, pg.url, shards, clientLayer, 4, 500, 10, 200);

    // 6. @ClusterSchema.Persisted durable RPCs (100 reqs @ c=16 through Postgres cluster_messages + cluster_replies)
    const persisted100C16 = await benchWorkload(
      r1,
      100,
      16,
      (i) =>
        Effect.flatMap(BloodProbe.client, (c) =>
          c(`dur-${i % 30}`).PersistedEcho(
            new PersistedEchoPayload({
              text: `persisted-${i}`,
              n: i,
              idempotencyKey: `bench-${kind}-${i}`,
            }),
          ),
        ),
      clientLayer,
    );

    // 7. Pull CountStream (8 concurrent streams x 100 Ack-gated chunks = 800 chunks)
    let streamPeakRss = r1.rssMb();
    const tStr0 = performance.now();
    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* BloodProbe.client;
        yield* Effect.forEach(
          Array.from({ length: 8 }, (_, s) => s),
          (s) =>
            client(`stream-${s}`)
              .CountStream({ count: 100, delayMs: 0 })
              .pipe(Stream.runCount),
          { concurrency: 8, discard: true },
        );
      }).pipe(Effect.provide(clientLayer)),
    );
    const streamMs = performance.now() - tStr0;
    streamPeakRss = Math.max(streamPeakRss, r1.rssMb());

    // 8. Rolling-deploy SIGTERM 300-shard handoff
    const r2 =
      kind === "blood"
        ? await spawnBloodRunner({
            pgUrl: pg.url,
            name: `${kind}-2`,
            group: "blood",
            shards,
            refreshMs: 150,
          })
        : await spawnTsRunner({
            pgUrl: pg.url,
            name: `${kind}-2`,
            group: "blood",
            availableGroups: ["blood"],
            shards,
            refreshMs: 150,
            disableAdvisory: true,
          });
    runners.push(r2);

    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* BloodProbe.client;
        let saw1 = false;
        let saw2 = false;
        for (let attempt = 0; attempt < 40 && !(saw1 && saw2); attempt++) {
          yield* Effect.sleep(Duration.millis(120));
          for (let i = 0; i < 30; i++) {
            const res = yield* client(`rb-${i}`).Echo({ text: "rb", n: i });
            if (res.runner === `${kind}-1`) saw1 = true;
            if (res.runner === `${kind}-2`) saw2 = true;
          }
        }
      }).pipe(Effect.provide(clientLayer)),
    );

    const tH0 = performance.now();
    const shutdownExitMs = await r1.stop();
    await Effect.runPromise(
      Effect.gen(function* () {
        const client = yield* BloodProbe.client;
        yield* Effect.forEach(
          Array.from({ length: 100 }, (_, i) => i),
          (i) => client(`ho-${i}`).Echo({ text: "post-deploy", n: i }),
          { concurrency: 25, discard: true },
        );
      }).pipe(Effect.provide(clientLayer)),
    );
    const handoffMs = performance.now() - tH0;

    return {
      kind,
      coldStartMs,
      idleRssMb,
      echoC32,
      compute500C32,
      compute2000C16,
      burst4Pods2000,
      pubsub250x10,
      persisted100C16,
      stream8x100: {
        chunksPerSec: (800 / streamMs) * 1000,
        totalMs: streamMs,
        peakRssMb: streamPeakRss,
      },
      handoffMs,
      shutdownExitMs,
    };
  } finally {
    for (const r of runners) {
      await r.stop().catch(() => {});
    }
    await pg.stop();
  }
}

async function benchBloodOtelOverhead() {
  const pg = await startEphemeralPg();
  const otlpPort = await pickFreePort();
  let receivedSpans = 0;
  const otlpServer = Bun.serve({
    hostname: "127.0.0.1",
    port: otlpPort,
    async fetch(req) {
      const body = (await req.json()) as any;
      for (const rs of body.resourceSpans ?? []) {
        for (const ss of rs.scopeSpans ?? []) {
          receivedSpans += (ss.spans ?? []).length;
        }
      }
      return Response.json({});
    },
  });
  const runners: SpawnedRunner[] = [];
  try {
    const clientLayer = makeClientLayer(pg.url, 300);
    const parent = Tracer.externalSpan({
      traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
      spanId: "00f067aa0ba902b7",
      sampled: true,
    });

    const rNoOtel = await spawnBloodRunner({ pgUrl: pg.url, name: "b-no-otel", group: "blood", shards: 300, refreshMs: 150 });
    runners.push(rNoOtel);
    // warmup
    await benchWorkload(rNoOtel, 100, 16, (i) => Effect.flatMap(BloodProbe.client, (c) => c(`w-${i%30}`).Echo({ text: "w", n: i })), clientLayer);
    const offRes = await benchWorkload(
      rNoOtel,
      2000,
      32,
      (i) => Effect.flatMap(BloodProbe.client, (c) => c(`o-${i%30}`).Echo({ text: "traced", n: i }).pipe(Effect.withParentSpan(parent))),
      clientLayer,
    );
    await rNoOtel.stop();

    const rOtel = await spawnBloodRunner({
      pgUrl: pg.url,
      name: "b-otel",
      group: "blood",
      shards: 300,
      refreshMs: 150,
      otelEndpoint: `http://127.0.0.1:${otlpPort}/v1/traces`,
      otelProtocol: "json",
    });
    runners.push(rOtel);
    await benchWorkload(rOtel, 100, 16, (i) => Effect.flatMap(BloodProbe.client, (c) => c(`w-${i%30}`).Echo({ text: "w", n: i })), clientLayer);
    receivedSpans = 0;
    const onRes = await benchWorkload(
      rOtel,
      2000,
      32,
      (i) => Effect.flatMap(BloodProbe.client, (c) => c(`o-${i%30}`).Echo({ text: "traced", n: i }).pipe(Effect.withParentSpan(parent))),
      clientLayer,
    );
    await rOtel.stop(); // flushes final batch!
    return { offRps: offRes.rps, onRps: onRes.rps, overheadPct: ((offRes.rps - onRes.rps) / offRes.rps) * 100, exportedSpans: receivedSpans };
  } finally {
    for (const r of runners) await r.stop().catch(() => {});
    otlpServer.stop(true);
    await pg.stop();
  }
}

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.floor(s.length / 2)]!;
}

function aggregate(runs: RunnerBenchResult[]): RunnerBenchResult {
  const kind = runs[0]!.kind;
  const aggScenario = (pick: (r: RunnerBenchResult) => BenchScenarioResult): BenchScenarioResult => ({
    rps: median(runs.map((r) => pick(r).rps)),
    totalMs: median(runs.map((r) => pick(r).totalMs)),
    p50Ms: median(runs.map((r) => pick(r).p50Ms)),
    p95Ms: median(runs.map((r) => pick(r).p95Ms)),
    p99Ms: median(runs.map((r) => pick(r).p99Ms)),
    peakRssMb: median(runs.map((r) => pick(r).peakRssMb)),
  });
  return {
    kind,
    coldStartMs: median(runs.map((r) => r.coldStartMs)),
    idleRssMb: median(runs.map((r) => r.idleRssMb)),
    echoC32: aggScenario((r) => r.echoC32),
    compute500C32: aggScenario((r) => r.compute500C32),
    compute2000C16: aggScenario((r) => r.compute2000C16),
    burst4Pods2000: aggScenario((r) => r.burst4Pods2000),
    pubsub250x10: {
      viewers: runs[0]!.pubsub250x10.viewers,
      deltas: 10,
      subscribeBurstMs: median(runs.map((r) => r.pubsub250x10.subscribeBurstMs)),
      fanoutMs: median(runs.map((r) => r.pubsub250x10.fanoutMs)),
      totalMs: median(runs.map((r) => r.pubsub250x10.totalMs)),
      framesPerSec: median(runs.map((r) => r.pubsub250x10.framesPerSec)),
      peakRssMb: median(runs.map((r) => r.pubsub250x10.peakRssMb)),
    },
    persisted100C16: aggScenario((r) => r.persisted100C16),
    stream8x100: {
      chunksPerSec: median(runs.map((r) => r.stream8x100.chunksPerSec)),
      totalMs: median(runs.map((r) => r.stream8x100.totalMs)),
      peakRssMb: median(runs.map((r) => r.stream8x100.peakRssMb)),
    },
    handoffMs: median(runs.map((r) => r.handoffMs)),
    shutdownExitMs: median(runs.map((r) => r.shutdownExitMs)),
  };
}

async function main() {
  const rounds = Number(process.argv[2] ?? "3");
  const tsRuns: RunnerBenchResult[] = [];
  const bloodRuns: RunnerBenchResult[] = [];

  for (let r = 0; r < rounds; r++) {
    console.log(`\n=== Alternating Round ${r + 1}/${rounds} ===`);
    const order: Array<"ts" | "blood"> = r % 2 === 0 ? ["ts", "blood"] : ["blood", "ts"];
    for (const kind of order) {
      const res = await benchmarkOne(kind);
      if (kind === "ts") tsRuns.push(res);
      else bloodRuns.push(res);
      console.log(
        `  [${kind.padEnd(5)}] cold=${res.coldStartMs.toFixed(0)}ms idleRSS=${res.idleRssMb.toFixed(1)}MB ` +
          `echo=${res.echoC32.rps.toFixed(0)}/s burst4p=${res.burst4Pods2000.rps.toFixed(0)}/s(p99=${res.burst4Pods2000.p99Ms.toFixed(1)}ms) ` +
          `pubsub2k=${res.pubsub250x10.totalMs.toFixed(0)}ms(sub=${res.pubsub250x10.subscribeBurstMs.toFixed(0)}ms,fan=${res.pubsub250x10.fanoutMs.toFixed(0)}ms,rss=${res.pubsub250x10.peakRssMb.toFixed(1)}MB) ` +
          `persisted=${res.persisted100C16.rps.toFixed(0)}/s(p50=${res.persisted100C16.p50Ms.toFixed(1)}ms) ` +
          `handoff=${res.handoffMs.toFixed(0)}ms`,
      );
    }
  }

  console.log("\n=== Measuring Blood OTel OTLP Batch Export Overhead ===");
  const otelOverhead = await benchBloodOtelOverhead();
  console.log(
    `  [otel ] off=${otelOverhead.offRps.toFixed(0)}/s on=${otelOverhead.onRps.toFixed(0)}/s ` +
      `delta=${otelOverhead.overheadPct.toFixed(1)}% exportedSpans=${otelOverhead.exportedSpans}`,
  );

  const summary = {
    rounds,
    ts: aggregate(tsRuns),
    blood: aggregate(bloodRuns),
    otelOverhead,
    raw: { ts: tsRuns, blood: bloodRuns },
  };

  const outPath = process.env.BENCH_OUT ?? "./bench-results.json";
  writeFileSync(outPath, JSON.stringify(summary, null, 2));
  console.log(`\nSaved median summary -> ${outPath}`);

  const { ts, blood } = summary;
  const rows = [
    ["Cold start to READY", `${ts.coldStartMs.toFixed(0)} ms`, `${blood.coldStartMs.toFixed(0)} ms`, `${(ts.coldStartMs / blood.coldStartMs).toFixed(1)}x faster`],
    ["Idle runner RSS", `${ts.idleRssMb.toFixed(1)} MB`, `${blood.idleRssMb.toFixed(1)} MB`, `${(ts.idleRssMb / blood.idleRssMb).toFixed(1)}x smaller`],
    ["Peak runner RSS (burst+pubsub)", `${Math.max(ts.burst4Pods2000.peakRssMb, ts.pubsub250x10.peakRssMb).toFixed(1)} MB`, `${Math.max(blood.burst4Pods2000.peakRssMb, blood.pubsub250x10.peakRssMb).toFixed(1)} MB`, `${(Math.max(ts.burst4Pods2000.peakRssMb, ts.pubsub250x10.peakRssMb) / Math.max(blood.burst4Pods2000.peakRssMb, blood.pubsub250x10.peakRssMb)).toFixed(1)}x smaller`],
    ["Echo unary (c=32) req/s", `${ts.echoC32.rps.toFixed(0)} /s`, `${blood.echoC32.rps.toFixed(0)} /s`, `${(blood.echoC32.rps / ts.echoC32.rps).toFixed(2)}x`],
    ["ComputeHash 500c (c=32) req/s", `${ts.compute500C32.rps.toFixed(0)} /s`, `${blood.compute500C32.rps.toFixed(0)} /s`, `${(blood.compute500C32.rps / ts.compute500C32.rps).toFixed(2)}x`],
    ["ComputeHash 2000c (4-pod) req/s", `${ts.burst4Pods2000.rps.toFixed(0)} /s`, `${blood.burst4Pods2000.rps.toFixed(0)} /s`, `${(blood.burst4Pods2000.rps / ts.burst4Pods2000.rps).toFixed(2)}x`],
    ["ComputeHash 2000c (4-pod) p99", `${ts.burst4Pods2000.p99Ms.toFixed(2)} ms`, `${blood.burst4Pods2000.p99Ms.toFixed(2)} ms`, `${(ts.burst4Pods2000.p99Ms / blood.burst4Pods2000.p99Ms).toFixed(2)}x`],
    ["PubSub 2,000 viewers total wall", `${ts.pubsub250x10.totalMs.toFixed(0)} ms`, `${blood.pubsub250x10.totalMs.toFixed(0)} ms`, `${(ts.pubsub250x10.totalMs / blood.pubsub250x10.totalMs).toFixed(2)}x`],
    ["PubSub 2,000 viewers 10-delta fanout", `${ts.pubsub250x10.fanoutMs.toFixed(0)} ms`, `${blood.pubsub250x10.fanoutMs.toFixed(0)} ms`, `${(ts.pubsub250x10.fanoutMs / blood.pubsub250x10.fanoutMs).toFixed(2)}x`],
    ["PubSub 2,000 viewers peak RSS", `${ts.pubsub250x10.peakRssMb.toFixed(1)} MB`, `${blood.pubsub250x10.peakRssMb.toFixed(1)} MB`, `${(ts.pubsub250x10.peakRssMb / blood.pubsub250x10.peakRssMb).toFixed(1)}x smaller`],
    ["Persisted RPC (c=16) req/s", `${ts.persisted100C16.rps.toFixed(0)} /s`, `${blood.persisted100C16.rps.toFixed(0)} /s`, `${(blood.persisted100C16.rps / ts.persisted100C16.rps).toFixed(2)}x`],
    ["Persisted RPC (c=16) p50", `${ts.persisted100C16.p50Ms.toFixed(2)} ms`, `${blood.persisted100C16.p50Ms.toFixed(2)} ms`, `${(ts.persisted100C16.p50Ms / blood.persisted100C16.p50Ms).toFixed(2)}x`],
    ["CountStream (8x100 Ack) ch/s", `${ts.stream8x100.chunksPerSec.toFixed(0)} /s`, `${blood.stream8x100.chunksPerSec.toFixed(0)} /s`, `${(blood.stream8x100.chunksPerSec / ts.stream8x100.chunksPerSec).toFixed(2)}x`],
    ["SIGTERM 300-shard handoff", `${ts.handoffMs.toFixed(0)} ms`, `${blood.handoffMs.toFixed(0)} ms`, `${(ts.handoffMs / blood.handoffMs).toFixed(2)}x`],
  ];
  console.log("\n=== FULL MEDIAN SUMMARY (3 alternating rounds, live Effect 4.2.1 TS client -> runner over TCP + Postgres) ===");
  for (const [k, a, b, d] of rows) {
    console.log(`${k.padEnd(36)} | TS: ${a.padStart(10)} | Blood: ${b.padStart(10)} | ${d}`);
  }
}

main().catch((err) => {
  console.error("BENCH FAILED:", err);
  process.exit(1);
});
