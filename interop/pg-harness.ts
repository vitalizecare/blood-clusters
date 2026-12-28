import { spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, rmSync, existsSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

export const BLOOD_BINARY = resolve(import.meta.dir, "../target/blood-probe-runner");
export const TS_RUNNER_SCRIPT = resolve(import.meta.dir, "./ts-probe-runner.ts");

export function pickFreePort(): Promise<number> {
  return new Promise((res, rej) => {
    const srv = createServer();
    srv.unref();
    srv.on("error", rej);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      if (!addr || typeof addr === "string") {
        srv.close(() => rej(new Error("failed to pick port")));
        return;
      }
      const port = addr.port;
      srv.close(() => res(port));
    });
  });
}

export interface EphemeralPg {
  readonly url: string;
  readonly port: number;
  readonly dataDir: string;
  readonly stop: () => Promise<void>;
}

function findPgBin(name: string): string {
  const candidates: string[] = [
    `/opt/homebrew/bin/${name}`,
    `/usr/local/bin/${name}`,
  ];
  for (const dir of ["/opt/homebrew/opt", "/usr/local/opt"]) {
    if (existsSync(dir)) {
      const pgDirs = readdirSync(dir)
        .filter((d) => d.startsWith("postgresql@"))
        .sort((a, b) => b.localeCompare(a, undefined, { numeric: true }));
      for (const d of pgDirs) {
        candidates.push(join(dir, d, "bin", name));
      }
    }
  }
  if (existsSync("/usr/lib/postgresql")) {
    const versions = readdirSync("/usr/lib/postgresql").sort((a, b) =>
      b.localeCompare(a, undefined, { numeric: true }),
    );
    for (const v of versions) {
      candidates.push(`/usr/lib/postgresql/${v}/bin/${name}`);
    }
  }
  candidates.push(`/usr/bin/${name}`);
  for (const p of candidates) {
    if (existsSync(p)) return p;
  }
  return name;
}

function runSyncOrThrow(bin: string, args: string[]) {
  const res = Bun.spawnSync([bin, ...args], { stdout: "pipe", stderr: "pipe" });
  if (res.exitCode !== 0) {
    throw new Error(
      `${bin} ${args.join(" ")} failed (${res.exitCode}): ${res.stderr.toString()}`,
    );
  }
}

export async function startEphemeralPg(): Promise<EphemeralPg> {
  const dataDir = mkdtempSync(join(tmpdir(), "blood-cluster-pg-"));
  const pgData = join(dataDir, "data");
  const sockDir = join(dataDir, "sock");
  Bun.spawnSync(["mkdir", "-p", sockDir]);

  const initdb = findPgBin("initdb");
  const pgCtl = findPgBin("pg_ctl");
  const createdb = findPgBin("createdb");

  runSyncOrThrow(initdb, [
    "-D",
    pgData,
    "-U",
    "postgres",
    "-A",
    "trust",
    "--no-locale",
    "-E",
    "UTF8",
  ]);

  const port = await pickFreePort();
  const logFile = join(dataDir, "postgres.log");
  runSyncOrThrow(pgCtl, [
    "-D",
    pgData,
    "-l",
    logFile,
    "-o",
    `-h 127.0.0.1 -p ${port} -k ${sockDir} -c fsync=off -c synchronous_commit=off -c full_page_writes=off`,
    "start",
  ]);

  runSyncOrThrow(createdb, ["-h", "127.0.0.1", "-p", String(port), "-U", "postgres", "cluster_test"]);

  const url = `postgres://postgres@127.0.0.1:${port}/cluster_test?sslmode=disable`;
  let stopped = false;

  return {
    url,
    port,
    dataDir,
    stop: async () => {
      if (stopped) return;
      stopped = true;
      try {
        Bun.spawnSync([pgCtl, "-D", pgData, "-m", "immediate", "stop"], {
          stdout: "ignore",
          stderr: "ignore",
        });
      } finally {
        rmSync(dataDir, { recursive: true, force: true });
      }
    },
  };
}

export interface ReadyInfo {
  readonly host: string;
  readonly port: number;
  readonly adminPort?: number;
  readonly name: string;
  readonly group: string;
  readonly shards: number;
}

export interface SpawnedRunner {
  readonly child: ChildProcess;
  readonly ready: ReadyInfo;
  readonly pid: number;
  readonly stderr: () => string;
  readonly rssMb: () => number;
  readonly stop: () => Promise<number>;
}

export function getProcessRssMb(pid: number): number {
  const res = Bun.spawnSync(["ps", "-o", "rss=", "-p", String(pid)], {
    stdout: "pipe",
    stderr: "ignore",
  });
  const kb = Number.parseInt(res.stdout.toString().trim(), 10);
  return Number.isFinite(kb) ? kb / 1024 : 0;
}

async function waitForReadyFile(
  readyFile: string,
  child: ChildProcess,
  getErr: () => string,
  timeoutMs = 15_000,
): Promise<ReadyInfo> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (child.exitCode !== null) {
      throw new Error(`Runner exited early (${child.exitCode}): ${getErr()}`);
    }
    if (existsSync(readyFile)) {
      const text = readFileSync(readyFile, "utf8").trim();
      if (text.endsWith("}")) {
        return JSON.parse(text) as ReadyInfo;
      }
    }
    await Bun.sleep(15);
  }
  throw new Error(`Timed out waiting for runner ready file (${readyFile}): ${getErr()}`);
}

export async function spawnBloodRunner(opts: {
  pgUrl: string;
  name: string;
  group?: string;
  shards?: number;
  refreshMs?: number;
  prefix?: string;
  port?: number;
  adminPort?: number;
  otelEndpoint?: string;
  otelProtocol?: "json" | "protobuf";
  env?: Record<string, string>;
  noPersisted?: boolean;
}): Promise<SpawnedRunner> {
  const workDir = mkdtempSync(join(tmpdir(), `blood-runner-${opts.name}-`));
  const readyFile = join(workDir, "ready.json");
  const args = [
    "--host",
    "127.0.0.1",
    "--port",
    String(opts.port ?? 0),
    "--pg-url",
    opts.pgUrl,
    "--prefix",
    opts.prefix ?? "cluster",
    "--group",
    opts.group ?? "blood",
    "--shards",
    String(opts.shards ?? 30),
    "--name",
    opts.name,
    "--refresh-ms",
    String(opts.refreshMs ?? 200),
    "--ready-file",
    readyFile,
  ];
  if (opts.adminPort !== undefined && opts.adminPort > 0) {
    args.push("--admin-port", String(opts.adminPort));
  }
  if (opts.otelEndpoint) {
    args.push("--otel-endpoint", opts.otelEndpoint);
    if (opts.otelProtocol) {
      args.push("--otel-protocol", opts.otelProtocol);
    }
  }
  if (opts.noPersisted) {
    args.push("--no-persisted");
  }
  let errBuf = "";
  const child = spawn(BLOOD_BINARY, args, {
    stdio: ["ignore", "pipe", "pipe"],
    env: opts.env ? { ...process.env, ...opts.env } : process.env,
  });
  child.stderr?.on("data", (d) => {
    errBuf += d.toString();
  });
  const ready = await waitForReadyFile(readyFile, child, () => errBuf);
  const pid = child.pid!;

  return {
    child,
    ready,
    pid,
    stderr: () => errBuf,
    rssMb: () => getProcessRssMb(pid),
    stop: async () => {
      const t0 = performance.now();
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise<void>((res) => {
          const timer = setTimeout(() => {
            child.kill("SIGKILL");
            res();
          }, 5000);
          child.once("exit", () => {
            clearTimeout(timer);
            res();
          });
        });
      }
      rmSync(workDir, { recursive: true, force: true });
      return performance.now() - t0;
    },
  };
}

export async function spawnTsRunner(opts: {
  pgUrl: string;
  name: string;
  group?: string;
  availableGroups?: string[];
  shards?: number;
  refreshMs?: number;
  prefix?: string;
  disableAdvisory?: boolean;
}): Promise<SpawnedRunner> {
  const workDir = mkdtempSync(join(tmpdir(), `ts-runner-${opts.name}-`));
  const readyFile = join(workDir, "ready.json");
  const port = await pickFreePort();
  const args = [
    "run",
    TS_RUNNER_SCRIPT,
    "--host",
    "127.0.0.1",
    "--port",
    String(port),
    "--pg-url",
    opts.pgUrl,
    "--prefix",
    opts.prefix ?? "cluster",
    "--group",
    opts.group ?? "blood",
    "--available-groups",
    (opts.availableGroups ?? [opts.group ?? "blood"]).join(","),
    "--shards",
    String(opts.shards ?? 30),
    "--name",
    opts.name,
    "--refresh-ms",
    String(opts.refreshMs ?? 200),
    "--ready-file",
    readyFile,
  ];
  if (opts.disableAdvisory) {
    args.push("--disable-advisory");
  }
  let errBuf = "";
  const child = spawn("bun", args, {
    cwd: import.meta.dir,
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stderr?.on("data", (d) => {
    errBuf += d.toString();
  });
  const ready = await waitForReadyFile(readyFile, child, () => errBuf);
  const pid = child.pid!;

  return {
    child,
    ready,
    pid,
    stderr: () => errBuf,
    rssMb: () => getProcessRssMb(pid),
    stop: async () => {
      const t0 = performance.now();
      if (child.exitCode === null) {
        child.kill("SIGTERM");
        await new Promise<void>((res) => {
          const timer = setTimeout(() => {
            child.kill("SIGKILL");
            res();
          }, 5000);
          child.once("exit", () => {
            clearTimeout(timer);
            res();
          });
        });
      }
      rmSync(workDir, { recursive: true, force: true });
      return performance.now() - t0;
    },
  };
}
