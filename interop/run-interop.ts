import { strict as assert } from "node:assert";
import { BunClusterSocket } from "@effect/platform-bun";
import { PgClient } from "@effect/sql-pg";
import { Duration, Effect, Exit, Fiber, Layer, Redacted, Stream, Tracer } from "effect";
import {
  BloodProbe,
  PersistedEchoPayload,
  ProbeError,
  TsEcho,
  computeHashPayload,
} from "./entities";
import { pickFreePort, spawnBloodRunner, spawnTsRunner, startEphemeralPg } from "./pg-harness";

function makeClientLayer(pgUrl: string, shards: number, availableShardGroups: string[]) {
  const PgLayer = PgClient.layer({
    url: Redacted.make(pgUrl),
    maxConnections: 6,
  });
  return BunClusterSocket.layer({
    clientOnly: true,
    storage: "sql",
    shardingConfig: {
      shardsPerGroup: shards,
      availableShardGroups,
      refreshAssignmentsInterval: Duration.millis(150),
      sendRetryInterval: Duration.millis(50),
      entityReplyPollInterval: Duration.millis(40),
    },
  }).pipe(Layer.provide(PgLayer));
}

interface ReceivedOtlpSpan {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  kind: number;
  status?: { code?: number; message?: string };
  attributes?: Array<{ key: string; value: { stringValue?: string } }>;
}

async function startLocalOtlpCollector() {
  const port = await pickFreePort();
  const spans: ReceivedOtlpSpan[] = [];
  const resourceAttrs: Array<Record<string, string>> = [];
  let protoBodies = 0;
  const server = Bun.serve({
    hostname: "127.0.0.1",
    port,
    async fetch(req) {
      if (new URL(req.url).pathname === "/v1/traces" && req.method === "POST") {
        const ct = req.headers.get("content-type") ?? "";
        if (ct.includes("application/x-protobuf")) {
          const buf = new Uint8Array(await req.arrayBuffer());
          if (buf.byteLength > 0) protoBodies++;
          return new Response(new Uint8Array(), {
            status: 200,
            headers: { "content-type": "application/x-protobuf" },
          });
        }
        const body = (await req.json()) as any;
        for (const rs of body.resourceSpans ?? []) {
          const rmap: Record<string, string> = {};
          for (const a of rs.resource?.attributes ?? []) {
            if (a.value?.stringValue !== undefined) {
              rmap[a.key] = a.value.stringValue;
            }
          }
          resourceAttrs.push(rmap);
          for (const ss of rs.scopeSpans ?? []) {
            for (const sp of ss.spans ?? []) {
              spans.push(sp);
            }
          }
        }
        return Response.json({});
      }
      return new Response("not found", { status: 404 });
    },
  });
  return {
    baseEndpoint: `http://127.0.0.1:${port}`,
    endpoint: `http://127.0.0.1:${port}/v1/traces`,
    spans,
    resourceAttrs,
    getProtoBodies: () => protoBodies,
    stop: () => server.stop(true),
  };
}

async function run() {
  const pg = await startEphemeralPg();
  const otlp = await startLocalOtlpCollector();
  const runners: Array<{ stop: () => Promise<number> }> = [];

  try {
    console.log(`[pg] Ephemeral Postgres running on 127.0.0.1:${pg.port}`);
    console.log(`[otlp] Local OTLP HTTP collector listening on ${otlp.endpoint}`);

    // =========================================================================
    // TEST 1: Unmodified TS Effect 4.2.1 Client -> Native Blood Runner
    // Zero TS config changes: default SchemaBinary + SqlRunnerStorage + OTel env + Admin probes!
    // =========================================================================
    const adminPort = await pickFreePort();
    const blood1 = await spawnBloodRunner({
      pgUrl: pg.url,
      name: "blood-1",
      group: "blood",
      shards: 30,
      refreshMs: 150,
      adminPort,
      // Exercise standard OTel env vars (base endpoint WITHOUT /v1/traces!)
      env: {
        OTEL_EXPORTER_OTLP_ENDPOINT: otlp.baseEndpoint,
        OTEL_EXPORTER_OTLP_PROTOCOL: "http/json",
        OTEL_SERVICE_NAME: "blood-cluster-probe",
        OTEL_RESOURCE_ATTRIBUTES: "deployment.environment=production",
        POD_NAME: "blood-probe-0",
      },
    });
    runners.push(blood1);
    console.log(
      `[blood-1] READY on ${blood1.ready.host}:${blood1.ready.port} (admin=${blood1.ready.adminPort}, ` +
        `shards=${blood1.ready.shards}, RSS=${blood1.rssMb().toFixed(1)} MB)`,
    );

    // Verify K8s admin probes immediately
    const healthRes = await fetch(`http://127.0.0.1:${adminPort}/api/admin/healthz`);
    assert.equal(healthRes.status, 200);
    const readyRes = await fetch(`http://127.0.0.1:${adminPort}/api/admin/readyz`);
    assert.equal(readyRes.status, 200);
    const readyBody = (await readyRes.json()) as { ready: boolean; shards: number };
    assert.equal(readyBody.ready, true);
    assert.equal(readyBody.shards, 30);
    console.log("  [PASS] 0. Admin probes (/api/admin/healthz 200, /api/admin/readyz 200, shards=30)");

    const clientLayer = makeClientLayer(pg.url, 30, ["default", "blood"]);

    const rootTraceId = "4bf92f3577b34da6a3ce929d0e0e4736";
    const rootSpanId = "00f067aa0ba902b7";

    await Effect.runPromise(
      Effect.gen(function* () {
        const probeClient = yield* BloodProbe.client;

        // 1a. Unary Echo across 10 different entity IDs (with live OTel trace propagation!)
        const parentSpan = Tracer.externalSpan({
          traceId: rootTraceId,
          spanId: rootSpanId,
          sampled: true,
        });
        for (let i = 0; i < 10; i++) {
          const client = probeClient(`entity-${i}`);
          const res = yield* client
            .Echo({ text: `hello-${i}`, n: i + 10 })
            .pipe(Effect.withParentSpan(parentSpan));
          assert.equal(res.echoed, `hello-${i}`);
          assert.equal(res.doubled, (i + 10) * 2);
          assert.equal(res.runner, "blood-1");
        }
        console.log("  [PASS] 1a. Unary Echo (10 entities across shards -> blood-1)");

        // 1b. Typed Schema.TaggedError (ProbeError) via Fail RPC and via Echo("__fail__")
        const failExit = yield* Effect.exit(
          probeClient("err-1").Fail({ reason: "unit-closed" }).pipe(Effect.withParentSpan(parentSpan)),
        );
        assert.ok(Exit.isFailure(failExit), "Fail RPC must return Exit.Failure");
        const err1 = failExit.cause.reasons[0];
        assert.equal(err1?._tag, "Fail");
        assert.ok(err1 && err1._tag === "Fail" && err1.error instanceof ProbeError);
        assert.equal((err1 as any).error.reason, "unit-closed");

        const failEchoExit = yield* Effect.exit(
          probeClient("err-2").Echo({ text: "__fail__", n: 1 }),
        );
        assert.ok(Exit.isFailure(failEchoExit));
        console.log("  [PASS] 1b. Typed Schema.TaggedError (ProbeError decoded cleanly in TS)");

        // 1c. Void RPC
        const voidRes = yield* probeClient("void-1").VoidOp({ key: "flush-cache" });
        assert.equal(voidRes, undefined);
        console.log("  [PASS] 1c. VoidOp RPC (Exit.Success(void))");

        // 1d. Pull Streaming RPC with Ack backpressure
        const streamItems = yield* probeClient("stream-1")
          .CountStream({ count: 12, delayMs: 2 })
          .pipe(Stream.runCollect);
        assert.deepEqual(Array.from(streamItems), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        console.log("  [PASS] 1d. CountStream with RpcMessage.Ack backpressure (12/12 chunks)");

        // 1e. Mid-stream Fiber.interrupt (Stream.take(3) cancels 1000-item Blood stream!)
        const tInt0 = performance.now();
        const taken = yield* probeClient("stream-2")
          .CountStream({ count: 1000, delayMs: 20 })
          .pipe(Stream.take(3), Stream.runCollect);
        const intMs = performance.now() - tInt0;
        assert.deepEqual(Array.from(taken), [0, 1, 2]);
        assert.ok(intMs < 1500, `interrupt took too long: ${intMs}ms`);
        console.log(
          `  [PASS] 1e. Mid-stream Stream.take(3) -> RpcMessage.Interrupt (${intMs.toFixed(1)} ms)`,
        );

        // 1f. Structured JSON + deterministic checksum verification
        const expected = computeHashPayload(42, 100, "blood-1");
        const got = yield* probeClient("hash-1").ComputeHash({ seed: 42, items: 100 });
        assert.equal(got.checksum, expected.checksum);
        assert.equal(got.payload, expected.payload);
        assert.equal(got.runner, "blood-1");
        console.log("  [PASS] 1f. ComputeHash (100-cell JSON payload & checksum byte-identical)");

        // =====================================================================
        // TEST 2: Live OpenTelemetry OTLP Trace Propagation (TS -> Blood -> OTLP HTTP)
        // =====================================================================
        // Wait briefly for Blood's 250ms periodic OTLP batch flush
        for (let w = 0; w < 20 && otlp.spans.length < 11; w++) {
          yield* Effect.sleep(Duration.millis(50));
        }
        const tracedEchoSpans = otlp.spans.filter(
          (s) => s.traceId === rootTraceId && s.name === "BloodProbe.Echo",
        );
        const tracedFailSpans = otlp.spans.filter(
          (s) => s.traceId === rootTraceId && s.name === "BloodProbe.Fail",
        );
        assert.ok(
          tracedEchoSpans.length >= 10,
          `Expected >=10 BloodProbe.Echo OTLP spans with TS traceId ${rootTraceId}, got ${tracedEchoSpans.length} (total=${otlp.spans.length})`,
        );
        assert.ok(
          tracedFailSpans.length >= 1 && tracedFailSpans[0]?.status?.code === 2,
          `Expected BloodProbe.Fail error OTLP span with status.code=2, got ${JSON.stringify(tracedFailSpans)}`,
        );
        const attrs = new Map(
          (tracedEchoSpans[0]!.attributes ?? []).map((a) => [a.key, a.value.stringValue]),
        );
        assert.equal(attrs.get("rpc.system"), "effect-cluster");
        assert.equal(attrs.get("rpc.service"), "BloodProbe");
        assert.equal(attrs.get("rpc.method"), "Echo");
        assert.ok(tracedEchoSpans[0]!.parentSpanId && tracedEchoSpans[0]!.parentSpanId.length === 16);
        assert.ok(
          otlp.resourceAttrs.some(
            (r) =>
              r["service.name"] === "blood-cluster-probe" &&
              r["deployment.environment"] === "production" &&
              r["k8s.pod.name"] === "blood-probe-0",
          ),
          `Expected standard OTel resource attrs, got ${JSON.stringify(otlp.resourceAttrs)}`,
        );
        const metricsText = yield* Effect.promise(() =>
          fetch(`http://127.0.0.1:${adminPort}/api/admin/metrics`).then((r) => r.text()),
        );
        assert.ok(metricsText.includes("blood_cluster_shards_acquired 30"), metricsText);
        assert.ok(metricsText.includes("blood_cluster_otel_spans_exported_total"), metricsText);
        console.log(
          `  [PASS] 2. Live async OTLP tracing + env normalization: ${otlp.spans.length} spans ` +
            `(traceId=${rootTraceId}, service.name=blood-cluster-probe, k8s.pod.name=blood-probe-0, error status=2)`,
        );

        // =====================================================================
        // TEST 3: Non-Blocking Reactor Pub/Sub (100 Simultaneous Streaming Viewers -> 0 threads/viewer!)
        // =====================================================================
        const VIEWERS = 100;
        const DELTAS = 5;
        const topic = "unit:icu-live";
        const receivedPerViewer: string[][] = Array.from({ length: VIEWERS }, () => []);
        let initialReady = 0;

        // Open 100 concurrent live SubscribeProjection streams (>12x the 8 pull-stream workers!)
        const viewerFibers = yield* Effect.forEach(
          Array.from({ length: VIEWERS }, (_, v) => v),
          (v) =>
            probeClient(`viewer-${v}`)
              .SubscribeProjection({ topic, cells: 50 })
              .pipe(
                Stream.take(1 + DELTAS),
                Stream.runForEach((frame) =>
                  Effect.sync(() => {
                    if (receivedPerViewer[v]!.length === 0) initialReady++;
                    receivedPerViewer[v]!.push(frame);
                  }),
                ),
                Effect.forkChild,
              ),
        );

        // Wait until all 100 viewers have received their initial snapshot
        for (let w = 0; w < 60 && initialReady < VIEWERS; w++) {
          yield* Effect.sleep(Duration.millis(25));
        }
        assert.equal(
          initialReady,
          VIEWERS,
          `Expected all ${VIEWERS} viewers to receive initial snapshot, got ${initialReady}`,
        );

        // Broadcast 5 live delta updates -> all 100 viewers receive all 5!
        for (let d = 0; d < DELTAS; d++) {
          const pubRes = yield* probeClient("publisher-1").PublishProjection({
            topic,
            delta: JSON.stringify({ seq: d, change: `shift-${d}` }),
          });
          assert.equal(pubRes.delivered, VIEWERS, `Delta ${d} delivered=${pubRes.delivered}`);
          assert.equal(pubRes.runner, "blood-1");
        }
        yield* Fiber.joinAll(viewerFibers);
        for (let v = 0; v < VIEWERS; v++) {
          assert.equal(receivedPerViewer[v]!.length, 1 + DELTAS);
          assert.ok(receivedPerViewer[v]![0]!.includes('"cells":['));
          assert.equal(receivedPerViewer[v]![DELTAS]!, JSON.stringify({ seq: DELTAS - 1, change: `shift-${DELTAS - 1}` }));
        }
        // Verify instant cleanup on disconnect/completion (subsequent publish delivers 0)
        yield* Effect.sleep(Duration.millis(50));
        const afterUnsub = yield* probeClient("publisher-1").PublishProjection({
          topic,
          delta: "after-all-closed",
        });
        assert.equal(afterUnsub.delivered, 0, `Expected 0 subscribers after Stream.take, got ${afterUnsub.delivered}`);
        console.log(
          `  [PASS] 3. Reactor Pub/Sub: ${VIEWERS} concurrent live TS viewers received snapshot + ` +
            `${DELTAS} broadcast deltas (0 worker threads held) and cleaned up to 0 on close!`,
        );

        // =====================================================================
        // TEST 4: @ClusterSchema.Persisted Durable RPCs + Deduplication + Typed Errors
        // =====================================================================
        const p1 = yield* probeClient("durable-1").PersistedEcho(
          new PersistedEchoPayload({ text: "durable-ok", n: 21, idempotencyKey: "idem-1" }),
        );
        assert.equal(p1.echoed, "durable-ok");
        assert.equal(p1.doubled, 42);
        assert.equal(p1.executions, 1);
        assert.equal(p1.runner, "blood-1");

        // Duplicate idempotencyKey returns cached Postgres reply WITHOUT re-running Blood handler!
        const p1Dup = yield* probeClient("durable-1").PersistedEcho(
          new PersistedEchoPayload({ text: "durable-ok", n: 21, idempotencyKey: "idem-1" }),
        );
        assert.equal(p1Dup.executions, 1, "Duplicate primaryKey must NOT re-execute Blood handler");

        // New idempotencyKey executes handler a second time (executions === 2)
        const p2 = yield* probeClient("durable-1").PersistedEcho(
          new PersistedEchoPayload({ text: "second-op", n: 5, idempotencyKey: "idem-2" }),
        );
        assert.equal(p2.doubled, 10);
        assert.equal(p2.executions, 2);

        // Typed failure persisted cleanly to cluster_replies and decoded in TS
        const pFail = yield* Effect.exit(
          probeClient("durable-2").PersistedEcho(
            new PersistedEchoPayload({ text: "__fail__", n: 0, idempotencyKey: "idem-fail-1" }),
          ),
        );
        assert.ok(Exit.isFailure(pFail));
        const pfReason = pFail.cause.reasons[0];
        assert.ok(pfReason && pfReason._tag === "Fail" && pfReason.error instanceof ProbeError);
        assert.equal((pfReason as any).error.reason, "persisted failure");
        console.log(
          "  [PASS] 4. @ClusterSchema.Persisted: durable execution, PrimaryKey deduplication (exec=1), & typed ProbeError via Postgres!",
        );
      }).pipe(Effect.provide(clientLayer)),
    );

    // =========================================================================
    // TEST 5: Crash-Recovery Durability (Enqueue while Blood is DOWN -> Boot fresh runner!)
    // =========================================================================
    await blood1.stop();
    const tCrash0 = performance.now();
    await Effect.runPromise(
      Effect.gen(function* () {
        const probeClient = yield* BloodProbe.client;
        // Fire persisted RPC while ZERO Blood runners exist -> TS writes cluster_messages & awaits cluster_replies!
        const pendingFiber = yield* probeClient("crash-entity")
          .PersistedEcho(
            new PersistedEchoPayload({
              text: "survived-crash",
              n: 99,
              idempotencyKey: "crash-recovery-1",
            }),
          )
          .pipe(Effect.forkChild);

        yield* Effect.sleep(Duration.millis(250));
        // Now boot fresh blood-2 (with Protobuf OTLP default!) -> claims unprocessed row from Postgres & writes cluster_replies!
        const blood2 = yield* Effect.promise(() =>
          spawnBloodRunner({
            pgUrl: pg.url,
            name: "blood-2",
            group: "blood",
            shards: 30,
            refreshMs: 150,
            env: {
              OTEL_EXPORTER_OTLP_ENDPOINT: otlp.baseEndpoint,
              OTEL_EXPORTER_OTLP_PROTOCOL: "http/protobuf",
              OTEL_SERVICE_NAME: "blood-cluster-proto",
            },
          }),
        );
        runners.push(blood2);
        const recovered = yield* Fiber.join(pendingFiber);
        assert.equal(recovered.echoed, "survived-crash");
        assert.equal(recovered.doubled, 198);
        assert.equal(recovered.runner, "blood-2");
        console.log(
          `  [PASS] 5. Crash recovery: persisted RPC enqueued with 0 runners -> claimed & completed by blood-2 in ${(performance.now() - tCrash0).toFixed(0)} ms!`,
        );
      }).pipe(Effect.provide(clientLayer)),
    );

    // =========================================================================
    // TEST 6: Polyglot Coexistence + Bidirectional TS <-> Blood Shared-Group Handoff
    // =========================================================================
    const tsDefault = await spawnTsRunner({
      pgUrl: pg.url,
      name: "ts-default-1",
      group: "default",
      availableGroups: ["default", "blood"],
      shards: 30,
      refreshMs: 150,
    });
    runners.push(tsDefault);

    const tsBlood = await spawnTsRunner({
      pgUrl: pg.url,
      name: "ts-blood-1",
      group: "blood",
      availableGroups: ["default", "blood"],
      shards: 30,
      refreshMs: 150,
      disableAdvisory: true,
    });
    runners.push(tsBlood);

    await Effect.runPromise(
      Effect.gen(function* () {
        const tsClient = yield* TsEcho.client;
        const bloodClient = yield* BloodProbe.client;

        // 6a. Coexistence: TS owns "default", mixed Blood+TS own "blood"
        yield* Effect.sleep(Duration.millis(300));
        const tsPing = yield* tsClient("ts-unit-1").Ping({ msg: "polyglot" });
        assert.equal(tsPing.reply, "ts:polyglot");
        assert.equal(tsPing.runner, "ts-default-1");

        let sawBlood = false;
        let sawTs = false;
        for (let attempt = 0; attempt < 40 && !(sawBlood && sawTs); attempt++) {
          yield* Effect.sleep(Duration.millis(150));
          for (let i = 0; i < 30; i++) {
            const r = yield* bloodClient(`mixed-${i}`).Echo({ text: "same-group", n: i });
            if (r.runner === "blood-2") sawBlood = true;
            if (r.runner === "ts-blood-1") sawTs = true;
          }
        }
        assert.ok(sawBlood && sawTs, `Expected mixed TS+Blood on "blood" (blood=${sawBlood}, ts=${sawTs})`);
        console.log("  [PASS] 6a. Polyglot coexistence + shared \"blood\" shard group (blood-2 + ts-blood-1)");

        // 6b. Stop ts-blood-1 -> blood-2 picks up all 30 shards
        const tToBlood = performance.now();
        yield* Effect.promise(() => tsBlood.stop());
        const afterTsStop = yield* Effect.forEach(
          Array.from({ length: 30 }, (_, i) => i),
          (i) => bloodClient(`to-blood-${i}`).Echo({ text: "handoff-to-blood", n: i }),
          { concurrency: 10 },
        );
        const toBloodMs = performance.now() - tToBlood;
        for (const r of afterTsStop) {
          assert.equal(r.runner, "blood-2");
        }
        console.log(
          `  [PASS] 6b. TS -> Blood live shard handoff: 30/30 shards moved to blood-2 in ${toBloodMs.toFixed(1)} ms`,
        );
        // Confirm blood-2's async Protobuf OTLP exporter delivered protobuf batches!
        for (let w = 0; w < 20 && otlp.getProtoBodies() < 1; w++) {
          yield* Effect.sleep(Duration.millis(50));
        }
        assert.ok(
          otlp.getProtoBodies() >= 1,
          `Expected >=1 OTLP application/x-protobuf batch from blood-2, got ${otlp.getProtoBodies()}`,
        );
        console.log(
          `  [PASS] 6c. Live async OTLP Protobuf export verified (${otlp.getProtoBodies()} protobuf batch(es))`,
        );
      }).pipe(Effect.provide(clientLayer)),
    );

    console.log("\nALL 6 POLYGLOT TS <-> BLOOD EFFECT CLUSTER INTEROP SUITES PASSED!");
  } finally {
    for (const r of runners) {
      await r.stop().catch(() => {});
    }
    otlp.stop();
    await pg.stop();
  }
}

run().catch((err) => {
  console.error("INTEROP FAILED:", err);
  process.exit(1);
});
