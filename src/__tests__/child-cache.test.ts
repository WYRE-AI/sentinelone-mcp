import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { ChildProcess } from "node:child_process";
import { Server } from "node:net";
import { hashCreds } from "../tenant-key.js";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { readdir } from "node:fs/promises";
import { createServer, request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { FastifyInstance } from "fastify";

vi.mock("node:fs/promises", async (importOriginal) => {
  const fs = await importOriginal<typeof import("node:fs/promises")>();
  return { ...fs, readdir: vi.fn(fs.readdir) };
});

// Env is read when a child is spawned or evicted, not at import, so this file
// can load alongside the other route tests.
process.env.MAX_CHILDREN = "1";
process.env.IDLE_EVICT_MS = "0";
process.env.SPAWN_READY_TIMEOUT_MS = "5000";
process.env.SPAWN_DELAY_MS = "150";

const root = mkdtempSync(join(tmpdir(), "s1-cache-"));
const python = join(root, "fake-python.mjs");
const spawnLog = join(root, "spawns.log");
const startupLog = join(root, "startup.log");
process.env.PURPLE_MCP_PYTHON = python;
process.env.PURPLE_MCP_DIR = root;
process.env.SPAWN_LOG = spawnLog;
process.env.SPAWN_MODE = "serve";

writeFileSync(
  python,
  `#!/usr/bin/env node
import http from "node:http";
import { appendFileSync, readFileSync } from "node:fs";
const args = process.argv;
const port = Number(args[args.indexOf("--port") + 1]);
if (process.env.SPAWN_LOG) appendFileSync(process.env.SPAWN_LOG, process.pid + "\\n");
// Startup window: from process start until the HTTP server is listening.
const mark = (event) => {
  if (process.env.STARTUP_LOG) appendFileSync(process.env.STARTUP_LOG, process.pid + " " + event + " " + Date.now() + "\\n");
};
mark("start");
process.on("SIGTERM", () => {
  mark("sigterm");
  if (process.env.IGNORE_SIGTERM === "1") return;
  if (process.env.EXIT_DELAY_MS) setTimeout(() => process.exit(0), Number(process.env.EXIT_DELAY_MS));
  else process.exit(0);
});
process.on("exit", () => mark("exit"));
const delay = Number(process.env.SPAWN_DELAY_MS || 0);
function start(mode) {
  if (mode === "fail") {
    process.exit(1);
    return;
  }
  http.createServer((req, res) => {
    let body = "";
    req.on("data", (c) => { body += c; });
    req.on("end", () => {
      const hang = process.env.HANG_MODE;
      // Readiness probes are "ping"; only hang real forwarded requests.
      if (hang && !body.includes('"ping"')) {
        if (hang === "stream") {
          res.writeHead(200, { "content-type": "text/event-stream" });
          res.write("event: message\\ndata: ");
        }
        return; // never answer / never finish
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: null, result: { ok: true } }));
    });
  }).listen(port, "127.0.0.1", () => mark("ready"));
}
if (process.env.EXIT_BEFORE_READY_MS) {
  // Exit during boot, before ever listening.
  setTimeout(() => process.exit(3), Number(process.env.EXIT_BEFORE_READY_MS));
} else if (process.env.SPAWN_GATE) {
  // Bound idle time if a test is interrupted before it releases the gate.
  const idleCap = setTimeout(() => process.exit(1), 30_000);
  const poll = setInterval(() => {
    let mode;
    try { mode = readFileSync(process.env.SPAWN_GATE, "utf8").trim(); } catch { return; }
    if (mode !== "serve" && mode !== "fail") return;
    clearInterval(poll);
    clearTimeout(idleCap);
    start(mode);
  }, 10);
} else {
  setTimeout(() => start(process.env.SPAWN_MODE), delay);
}
`,
);
chmodSync(python, 0o755);
writeFileSync(spawnLog, "");
writeFileSync(startupLog, "");

const INITIALIZE = {
  jsonrpc: "2.0",
  id: 1,
  method: "initialize",
  params: {
    protocolVersion: "2025-03-26",
    capabilities: {},
    clientInfo: { name: "cache-test", version: "0" },
  },
};

function pids(): string[] {
  return readFileSync(spawnLog, "utf8")
    .split("\n")
    .map((line) => line.trim())
    .filter(Boolean);
}

describe("tenant child cache", () => {
  let app: FastifyInstance;
  let evictIdleChildren: (now?: number) => void;
  let shutdownChildren: (signal: string) => void;
  let queuedColdStartCount: () => number;
  let coldStartCallerRecordCount: () => number;
  let queuedColdStartCallerCount: () => number;

  beforeAll(async () => {
    const mod = await import("../app.js");
    evictIdleChildren = mod.evictIdleChildren;
    shutdownChildren = mod.shutdownChildren;
    queuedColdStartCount = mod.queuedColdStartCount;
    coldStartCallerRecordCount = mod.coldStartCallerRecordCount;
    queuedColdStartCallerCount = mod.queuedColdStartCallerCount;
    app = mod.buildApp({ logger: false, s2sSecret: "" });
    await app.ready();
  });

  beforeEach(() => {
    process.env.MAX_CHILDREN = "1";
    process.env.IDLE_EVICT_MS = "0";
    process.env.SPAWN_READY_TIMEOUT_MS = "5000";
    process.env.SPAWN_DELAY_MS = "150";
    process.env.PURPLE_MCP_PYTHON = python;
    process.env.PURPLE_MCP_DIR = root;
    process.env.SPAWN_LOG = spawnLog;
    process.env.SPAWN_MODE = "serve";
    delete process.env.SPAWN_GATE;
    delete process.env.SPAWN_QUEUE_TIMEOUT_MS;
    delete process.env.HANG_MODE;
    delete process.env.EXIT_DELAY_MS;
    delete process.env.EXIT_BEFORE_READY_MS;
    delete process.env.MAX_PENDING_COLD_STARTS;
    delete process.env.MAX_QUEUED_CALLERS_PER_TENANT;
    delete process.env.IGNORE_SIGTERM;
    delete process.env.UPSTREAM_TIMEOUT_MS;
    delete process.env.MAX_CONCURRENT_SPAWNS;
    process.env.STARTUP_LOG = startupLog;
  });

  afterEach(async () => {
    process.env.IDLE_EVICT_MS = "0";
    await new Promise((r) => setTimeout(r, 10));
    evictIdleChildren();
    await new Promise((r) => setTimeout(r, 30));
    writeFileSync(spawnLog, "");
writeFileSync(startupLog, "");
  });

  afterAll(async () => {
    shutdownChildren("test");
    app.server.closeAllConnections();
    await app.close();
    rmSync(root, { recursive: true, force: true });
  });

  async function post(token: string, baseUrl: string) {
    return app.inject({
      method: "POST",
      url: "/mcp",
      headers: {
        "content-type": "application/json",
        accept: "application/json, text/event-stream",
        "x-s1-api-token": token,
        "x-s1-console-url": baseUrl,
      },
      payload: INITIALIZE,
    });
  }

  it.each([
    ["invalid", 8],
    ["0", 8],
    ["1.5", 8],
    ["100", 64],
  ] as const)("limits live callers during admission with a setting of %s", async (setting, limit) => {
    process.env.MAX_QUEUED_CALLERS_PER_TENANT = setting;
    // Pause allocation so every joiner observes the same admitting start.
    let allocation: Server | undefined;
    const listen = vi.spyOn(Server.prototype, "listen").mockImplementationOnce(function (this: Server) {
      allocation = this;
      return this;
    });
    const join = () => post("shared", "https://admitting.sentinelone.net");
    const waiting = Array.from({ length: limit }, join);
    try {
      expect(await waitFor(() => coldStartCallerRecordCount() === limit, 1_000)).toBe(true);
      const excess = await join();
      expect(excess.statusCode).toBe(503);
      expect(excess.headers["retry-after"]).toBe("5");
      expect(excess.json().error).toMatchObject({ code: -32005, data: { retryable: true } });
      expect(coldStartCallerRecordCount()).toBe(limit);
    } finally {
      listen.mockRestore();
      allocation?.emit("error", new Error("test allocation stopped"));
      await Promise.all(waiting);
    }
    expect(coldStartCallerRecordCount()).toBe(0);
  });

  it("shares one in-flight spawn and waits until that child is listening", async () => {
    const [a, b] = await Promise.all([
      post("tok-shared", "https://shared.sentinelone.net"),
      post("tok-shared", "https://shared.sentinelone.net"),
    ]);
    expect(a.statusCode).toBe(200);
    expect(b.statusCode).toBe(200);
    expect(pids()).toHaveLength(1);

    const again = await post("tok-shared", "https://shared.sentinelone.net");
    expect(again.statusCode).toBe(200);
    expect(pids()).toHaveLength(1);

    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(1);
  });

  it.runIf(process.platform === "linux")("redacts procfs errors during readiness", async () => {
    vi.mocked(readdir).mockImplementationOnce(async (path) => {
      throw Object.assign(new Error(`EACCES: permission denied, scandir '${path}'`), { code: "EACCES" });
    });
    const response = await post("cold", "https://procfs.sentinelone.net");
    expect(response.statusCode).toBe(502);
    expect(response.json()).toEqual({
      jsonrpc: "2.0",
      id: null,
      error: {
        code: -32002,
        message: "Failed to start SentinelOne MCP server: purple-mcp listener check unavailable",
      },
    });
  });

  it.runIf(process.platform === "linux")("keeps a warm child when procfs is unreadable", async () => {
    const request = () => post("warm", "https://procfs.sentinelone.net");
    expect((await request()).statusCode).toBe(200);
    const [pid] = pids();
    const denied = new Error(`EACCES: permission denied, scandir '/proc/${pid}/fd'`);
    vi.mocked(readdir).mockRejectedValueOnce(Object.assign(denied, { code: "EACCES" }));
    const response = await request();
    expect(readdir).toHaveBeenLastCalledWith(`/proc/${pid}/fd`);
    expect(response.statusCode).toBe(502);
    expect(response.json().error).toEqual({
      code: -32002,
      message: "Failed to start SentinelOne MCP server: purple-mcp listener check unavailable",
    });
    expect(response.body).not.toContain("/proc");
    expect(response.body).not.toContain(String(pid));
    expect(response.body).not.toContain("EACCES");
    expect((await request()).statusCode).toBe(200);
    expect(pids()).toEqual([pid]);
    expect(alive(pid!)).toBe(true);
  });

  it.runIf(process.platform === "linux")("discards a warm child that no longer owns the listener", async () => {
    const request = () => post("warm", "https://mismatch.sentinelone.net");
    expect((await request()).statusCode).toBe(200);
    const [pid] = pids();
    vi.mocked(readdir).mockResolvedValueOnce([]);
    const response = await request();
    expect(response.statusCode).toBe(502);
    expect(response.json().error).toEqual({
      code: -32002,
      message: "Failed to start SentinelOne MCP server: Cannot verify purple-mcp listener ownership",
    });
    expect(await waitFor(() => !alive(pid!), 1_000)).toBe(true);
  });

  it.runIf(process.platform === "linux")("rejects readiness from a foreign loopback listener", async () => {
    process.env.SPAWN_GATE = join(root, "never-open");
    const bodies: string[] = [];
    const foreign = createServer((req, res) => {
      let body = "";
      req.on("data", (chunk) => { body += chunk; });
      req.on("end", () => {
        bodies.push(body);
        res.end("{}");
      });
    });
    // Bind the allocated port in the test process before the first probe.
    const realFetch = globalThis.fetch;
    const probe = vi.spyOn(globalThis, "fetch").mockImplementationOnce(async (input, init) => {
      const port = Number(new URL(String(input)).port);
      await new Promise<void>((resolve, reject) => {
        foreign.once("error", reject);
        foreign.listen(port, "127.0.0.1", resolve);
      });
      return realFetch(input, init);
    });
    try {
      const response = await post("foreign", "https://foreign.sentinelone.net");
      expect(response.statusCode).toBe(502);
      expect(response.json().error).toEqual({
        code: -32002,
        message: "Failed to start SentinelOne MCP server: Cannot verify purple-mcp listener ownership",
      });
      expect(bodies.map((body) => JSON.parse(body).method)).toEqual(["ping"]);
    } finally {
      probe.mockRestore();
      foreign.closeAllConnections();
      foreign.close();
    }
  });

  it("reuses a still-starting child after the first ready timeout", async () => {
    process.env.SPAWN_READY_TIMEOUT_MS = "600";
    const gate = join(mkdtempSync(join(root, "reuse-")), "gate");
    process.env.SPAWN_GATE = gate;

    const first = await post("tok-slow-start", "https://slow-start.sentinelone.net");
    expect(first.statusCode).toBe(502);
    expect(first.json().error.code).toBe(-32002);
    expect(first.json().error.message).toContain("did not become ready");

    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(1);
    expect(pids()).toHaveLength(1);

    writeFileSync(gate, "serve");
    const second = await post("tok-slow-start", "https://slow-start.sentinelone.net");
    expect(second.statusCode).toBe(200);
    expect(pids()).toHaveLength(1);
  });

  it.each([
    { mode: "fail", message: "exited before ready" },
    { mode: "serve", message: "did not become ready" },
  ])("forgets the child when the follow-up wait fails ($mode)", async ({ mode, message }) => {
    process.env.SPAWN_READY_TIMEOUT_MS = "600";
    const gate = join(mkdtempSync(join(root, "follow-up-")), "gate");
    process.env.SPAWN_GATE = gate;
    const token = `tok-follow-up-${mode}`;
    const baseUrl = `https://follow-up-${mode}.sentinelone.net`;

    const first = await post(token, baseUrl);
    expect(first.statusCode).toBe(502);
    expect(first.json().error.message).toContain("did not become ready");
    const mid = await app.inject({ method: "GET", url: "/health" });
    expect(mid.json().tenants).toBe(1);
    expect(pids()).toHaveLength(1);

    if (mode === "fail") writeFileSync(gate, "fail");
    const second = await post(token, baseUrl);
    expect(second.statusCode).toBe(502);
    expect(second.json().error.code).toBe(-32002);
    expect(second.json().error.message).toContain(message);
    expect(pids()).toHaveLength(1);
    expect(await waitFor(async () => {
      const health = await app.inject({ method: "GET", url: "/health" });
      return health.json().tenants === 0;
    }, 1_000)).toBe(true);
  });

  it.each([undefined, "", "  ", "nope", "0", "-1", "1.5", "Infinity"])(
    "falls back to the default ready timeout for %s",
    async (value) => {
      if (value === undefined) delete process.env.SPAWN_READY_TIMEOUT_MS;
      else process.env.SPAWN_READY_TIMEOUT_MS = value;

      const response = await post("tok-timeout-default", "https://timeout-default.sentinelone.net");
      expect(response.statusCode).toBe(200);
      expect(pids()).toHaveLength(1);
    },
  );

  it("counts a still-starting child toward MAX_CHILDREN through the bounded wait", async () => {
    process.env.MAX_CONCURRENT_SPAWNS = "2";
    const gate = join(mkdtempSync(join(root, "busy-")), "gate");
    process.env.SPAWN_GATE = gate;
    const a = post("tok-a", "https://a.sentinelone.net");
    try {
      expect(await waitFor(() => pids().length === 1, 1_000)).toBe(true);
      const failed = await post("tok-b", "https://b.sentinelone.net");
      expect(failed.statusCode).toBe(502);
      expect(failed.json().error.message).toContain("capacity limit");
      expect(pids()).toHaveLength(1);
    } finally {
      writeFileSync(gate, "serve");
    }
    expect((await a).statusCode).toBe(200);
  }, 8_000);

  it("gives every waiter the spawn failure instead of a connection error", async () => {
    process.env.SPAWN_MODE = "fail";
    const [a, b] = await Promise.all([
      post("tok-fail", "https://fail.sentinelone.net"),
      post("tok-fail", "https://fail.sentinelone.net"),
    ]);
    expect(a.statusCode).toBe(502);
    expect(b.statusCode).toBe(502);
    expect(a.json().error.code).toBe(-32002);
    expect(b.json().error.code).toBe(-32002);
    expect(a.json().error.message).not.toContain("upstream unreachable");
    expect(b.json().error.message).not.toContain("upstream unreachable");
    expect(pids()).toHaveLength(1);
    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(0);
  });

  it("does not evict a child that is still starting", async () => {
    process.env.SPAWN_DELAY_MS = "400";
    const pending = post("tok-boot", "https://boot.sentinelone.net");
    await new Promise((r) => setTimeout(r, 40));
    evictIdleChildren();
    const mid = await app.inject({ method: "GET", url: "/health" });
    expect(mid.json().tenants).toBe(1);
    const res = await pending;
    expect(res.statusCode).toBe(200);
    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(1);
    expect(pids()).toHaveLength(1);
  });

  it("falls back to the default cap when MAX_CHILDREN is not a positive integer", async () => {
    process.env.MAX_CHILDREN = "nope";
    const [a, b] = await Promise.all([
      post("tok-cap-a", "https://a.sentinelone.net"),
      post("tok-cap-b", "https://b.sentinelone.net"),
    ]);
    expect(a.statusCode).toBe(200);
    expect(b.statusCode).toBe(200);
    expect(pids()).toHaveLength(2);
    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().maxTenants).toBe(50);
    expect(health.json().tenants).toBe(2);
  });

  it("does not drop a replacement child when the evicted process exits", async () => {
    const first = await post("tok-replace", "https://replace.sentinelone.net");
    expect(first.statusCode).toBe(200);
    expect(pids()).toHaveLength(1);

    await new Promise((r) => setTimeout(r, 15));
    evictIdleChildren();

    const second = await post("tok-replace", "https://replace.sentinelone.net");
    expect(second.statusCode).toBe(200);
    expect(pids()).toHaveLength(2);

    for (let i = 0; i < 8; i++) {
      const health = await app.inject({ method: "GET", url: "/health" });
      expect(health.json().tenants).toBe(1);
      await new Promise((r) => setTimeout(r, 25));
    }
  });

  it("evicts the least-recently-used idle child when at MAX_CHILDREN", async () => {
    process.env.MAX_CHILDREN = "2";
    process.env.IDLE_EVICT_MS = "60000";

    expect((await post("tok-lru-a", "https://lru-a.sentinelone.net")).statusCode).toBe(200);
    await new Promise((r) => setTimeout(r, 15));
    expect((await post("tok-lru-b", "https://lru-b.sentinelone.net")).statusCode).toBe(200);
    expect(pids()).toHaveLength(2);

    // Tenant C should evict Tenant A (LRU idle) and keep Tenant B warm.
    expect((await post("tok-lru-c", "https://lru-c.sentinelone.net")).statusCode).toBe(200);
    expect(pids()).toHaveLength(3);

    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(2);

    // Tenant B is still warm (no new spawn).
    expect((await post("tok-lru-b", "https://lru-b.sentinelone.net")).statusCode).toBe(200);
    expect(pids()).toHaveLength(3);
  });

  type Mark = { pid: string; event: string; t: number };
  function marks(): Mark[] {
    return readFileSync(startupLog, "utf8")
      .split("\n")
      .filter(Boolean)
      .map((line) => {
        const [pid, event, t] = line.trim().split(" ");
        return { pid: pid!, event: event!, t: Number(t) };
      });
  }
  function markTime(pid: string, event: string): number | undefined {
    return marks().find((m) => m.pid === pid && m.event === event)?.t;
  }

  it("serializes cold spawns when MAX_CONCURRENT_SPAWNS is 1", async () => {
    process.env.MAX_CHILDREN = "2";
    process.env.MAX_CONCURRENT_SPAWNS = "1";
    process.env.SPAWN_DELAY_MS = "300";
    process.env.IDLE_EVICT_MS = "60000";
    writeFileSync(startupLog, "");

    const [a, b] = await Promise.all([
      post("tok-ser-a", "https://ser-a.sentinelone.net"),
      post("tok-ser-b", "https://ser-b.sentinelone.net"),
    ]);
    expect(a.statusCode).toBe(200);
    expect(b.statusCode).toBe(200);
    const spawned = pids();
    expect(spawned).toHaveLength(2);

    // Compare startup windows (process start -> listening). Without the
    // semaphore both children start together and the windows overlap.
    const windows = spawned.map((pid) => ({
      start: markTime(pid, "start")!,
      ready: markTime(pid, "ready")!,
    }));
    for (const w of windows) {
      expect(Number.isFinite(w.start)).toBe(true);
      expect(Number.isFinite(w.ready)).toBe(true);
    }
    windows.sort((x, y) => x.start - y.start);
    expect(windows[1]!.start).toBeGreaterThanOrEqual(windows[0]!.ready);
  });

  it("holds the spawn permit while a timed-out child keeps starting", async () => {
    process.env.MAX_CHILDREN = "2";
    process.env.MAX_CONCURRENT_SPAWNS = "1";
    process.env.SPAWN_READY_TIMEOUT_MS = "500";
    process.env.IDLE_EVICT_MS = "60000";
    const gate = join(mkdtempSync(join(root, "permit-")), "gate");
    process.env.SPAWN_GATE = gate;
    writeFileSync(startupLog, "");

    const first = await post("tok-permit-a", "https://permit-a.sentinelone.net");
    expect(first.statusCode).toBe(502);
    expect(first.json().error.message).toContain("did not become ready");
    expect(pids()).toHaveLength(1);

    // A is retained and still starting, so B must wait for the permit.
    const second = post("tok-permit-b", "https://permit-b.sentinelone.net");
    await new Promise((r) => setTimeout(r, 300));
    expect(pids()).toHaveLength(1);

    writeFileSync(gate, "serve");
    expect((await second).statusCode).toBe(200);
    expect(pids()).toHaveLength(2);
    const [pidA, pidB] = pids();
    expect(markTime(pidB!, "start")!).toBeGreaterThanOrEqual(markTime(pidA!, "ready")!);
  });

  it("does not spawn a replacement until the evicted child has exited", async () => {
    process.env.MAX_CHILDREN = "1";
    process.env.IDLE_EVICT_MS = "60000";
    process.env.EXIT_DELAY_MS = "700";
    writeFileSync(startupLog, "");

    expect((await post("tok-exit-a", "https://exit-a.sentinelone.net")).statusCode).toBe(200);
    expect((await post("tok-exit-b", "https://exit-b.sentinelone.net")).statusCode).toBe(200);
    const spawned = pids();
    expect(spawned).toHaveLength(2);
    const exitA = markTime(spawned[0]!, "exit");
    const startB = markTime(spawned[1]!, "start");
    expect(exitA).toBeDefined();
    expect(startB!).toBeGreaterThanOrEqual(exitA!);
  });

  describe("upstream timeout and client abort (listening server)", () => {
    let base = "";
    beforeAll(async () => {
      await app.listen({ host: "127.0.0.1", port: 0 });
      const addr = app.server.address();
      base = "http://127.0.0.1:" + (addr && typeof addr === "object" ? addr.port : 0);
    });

    function send(token: string, baseUrl: string, signal?: AbortSignal) {
      return fetch(base + "/mcp", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "x-s1-api-token": token,
          "x-s1-console-url": baseUrl,
        },
        body: JSON.stringify(INITIALIZE),
        signal,
      });
    }

    async function tenants(): Promise<number> {
      const h = await app.inject({ method: "GET", url: "/health" });
      return h.json().tenants as number;
    }

    it.each(["headers", "stream"])(
      "times out a hung upstream (%s) and frees the child for eviction",
      async (mode) => {
        process.env.MAX_CHILDREN = "1";
        process.env.IDLE_EVICT_MS = "60000";
        process.env.UPSTREAM_TIMEOUT_MS = "400";
        process.env.HANG_MODE = mode;

        const res = await send("tok-hang-" + mode, "https://hang.sentinelone.net");
        if (mode === "headers") {
          expect(res.status).toBe(504);
          const body = (await res.json()) as { error: { code: number } };
          expect(body.error.code).toBe(-32004);
        } else {
          expect(res.status).toBe(200);
          // The stream is cut when the deadline passes.
          await res.text().catch(() => "");
        }

        // The hung child is idle again, so another tenant can evict it.
        delete process.env.HANG_MODE;
      delete process.env.EXIT_BEFORE_READY_MS;
        const other = await send("tok-after-" + mode, "https://after.sentinelone.net");
        expect(other.status).toBe(200);
        await other.text();
        expect(pids()).toHaveLength(2);
      },
    );

    it.each(["headers", "stream"])(
      "releases the child when the client disconnects (%s)",
      async (mode) => {
        process.env.MAX_CHILDREN = "1";
        process.env.IDLE_EVICT_MS = "60000";
        process.env.HANG_MODE = mode;

        const ac = new AbortController();
        const pending = send("tok-abort-" + mode, "https://abort.sentinelone.net", ac.signal).catch(
          () => null,
        );
        await new Promise((r) => setTimeout(r, 600));
        expect(pids()).toHaveLength(1);
        ac.abort();
        await pending;
        await new Promise((r) => setTimeout(r, 200));

        delete process.env.HANG_MODE;
        const other = await send("tok-after-abort-" + mode, "https://after-abort.sentinelone.net");
        expect(other.status).toBe(200);
        await other.text();
        expect(pids()).toHaveLength(2);
        expect(await tenants()).toBe(1);
      },
    );
  });

  function alive(pid: string): boolean {
    try {
      process.kill(Number(pid), 0);
      return true;
    } catch {
      return false;
    }
  }

  async function waitFor(cond: () => boolean | Promise<boolean>, ms: number): Promise<boolean> {
    const end = Date.now() + ms;
    while (Date.now() < end) {
      if (await cond()) return true;
      await new Promise((r) => setTimeout(r, 25));
    }
    return cond();
  }

  it("escalates idle-sweep eviction to SIGKILL and frees the slot", async () => {
    process.env.MAX_CHILDREN = "1";
    process.env.IDLE_EVICT_MS = "60000";
    process.env.IGNORE_SIGTERM = "1";
    writeFileSync(startupLog, "");

    expect((await post("tok-sweep-a", "https://sweep-a.sentinelone.net")).statusCode).toBe(200);
    const [pidA] = pids();
    expect(pidA).toBeDefined();

    evictIdleChildren(Date.now() + 120_000);
    // Still alive right after SIGTERM: the slot stays charged while it retires.
    expect(alive(pidA!)).toBe(true);
    let health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(1);

    // SIGKILL follows the 2 s grace period.
    expect(await waitFor(() => !alive(pidA!), 4_500)).toBe(true);
    // SIGKILL skips the child exit handler; process exit is observed by the wrapper.
    health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(0);

    delete process.env.IGNORE_SIGTERM;
    expect((await post("tok-sweep-b", "https://sweep-b.sentinelone.net")).statusCode).toBe(200);
  }, 10_000);

  describe("caller disconnect while queued (listening server)", () => {
    let base = "";
    beforeAll(async () => {
      if (!app.server.listening) await app.listen({ host: "127.0.0.1", port: 0 });
      const addr = app.server.address();
      base = "http://127.0.0.1:" + (addr && typeof addr === "object" ? addr.port : 0);
    });

    function send(token: string, baseUrl: string, signal?: AbortSignal) {
      return fetch(base + "/mcp", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "x-s1-api-token": token,
          "x-s1-console-url": baseUrl,
        },
        body: JSON.stringify(INITIALIZE),
        signal,
      });
    }

    it("does not spawn a child for a caller that disconnects in the cold-start queue", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      const gate = join(mkdtempSync(join(root, "queue-")), "gate");
      process.env.SPAWN_GATE = gate;

      // A holds the only cold-start permit until the gate opens.
      const a = send("tok-q-a", "https://q-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);

      // B queues behind A, then disconnects.
      const ac = new AbortController();
      const b = send("tok-q-b", "https://q-b.sentinelone.net", ac.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 300));
      expect(pids()).toHaveLength(1);
      ac.abort();
      await b;
      await new Promise((r) => setTimeout(r, 200));

      delete process.env.SPAWN_GATE;
      writeFileSync(gate, "serve");
      const ra = await a;
      expect(ra?.status).toBe(200);

      // C queues after B left and must get the permit once A is ready.
      const rc = await send("tok-q-c", "https://q-c.sentinelone.net");
      expect(rc.status).toBe(200);
      await rc.text();
      await new Promise((r) => setTimeout(r, 300));
      // Only A and C were ever spawned.
      expect(pids()).toHaveLength(2);
    }, 15_000);

    it("does not spawn a queued child after every caller for that tenant disconnects", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      const gate = join(mkdtempSync(join(root, "queue2-")), "gate");
      process.env.SPAWN_GATE = gate;

      const a = send("tok-q2-a", "https://q2-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);

      // Two callers for tenant B queue behind A on one shared child.
      const ac1 = new AbortController();
      const ac2 = new AbortController();
      const b1 = send("tok-q2-b", "https://q2-b.sentinelone.net", ac1.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 200));
      const b2 = send("tok-q2-b", "https://q2-b.sentinelone.net", ac2.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 200));
      expect(pids()).toHaveLength(1);
      ac1.abort();
      await b1;
      ac2.abort();
      await b2;
      await new Promise((r) => setTimeout(r, 200));

      delete process.env.SPAWN_GATE;
      writeFileSync(gate, "serve");
      expect((await a)?.status).toBe(200);
      const rc = await send("tok-q2-c", "https://q2-c.sentinelone.net");
      expect(rc.status).toBe(200);
      await rc.text();
      await new Promise((r) => setTimeout(r, 300));
      // Only A and C were spawned; B never started.
      expect(pids()).toHaveLength(2);
    }, 15_000);
    it("drops a queued tenant start when its last remaining caller disconnects", async () => {
      process.env.MAX_CHILDREN = "2";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      const gate = join(mkdtempSync(join(root, "queue3-")), "gate");
      process.env.SPAWN_GATE = gate;

      // A holds the only cold-start permit until the gate opens.
      const a = send("tok-q3-a", "https://q3-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);

      // B's creating caller queues, then a second caller joins the same child.
      const ac1 = new AbortController();
      const ac2 = new AbortController();
      const b1 = send("tok-q3-b", "https://q3-b.sentinelone.net", ac1.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 200));
      const b2 = send("tok-q3-b", "https://q3-b.sentinelone.net", ac2.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 200));
      ac1.abort();
      await b1;
      // Let the server observe B1's disconnect before B2 leaves.
      await new Promise((r) => setTimeout(r, 300));
      // B2 is still connected, so B stays queued.
      expect(queuedColdStartCount()).toBe(1);

      // The last caller for B leaves: B must leave the queue and free its slot.
      ac2.abort();
      await b2;
      let tenantsAfter = -1;
      const deadline = Date.now() + 2_000;
      while (Date.now() < deadline) {
        tenantsAfter = (await app.inject({ method: "GET", url: "/health" })).json().tenants;
        if (tenantsAfter === 1) break;
        await new Promise((r) => setTimeout(r, 25));
      }
      expect(tenantsAfter).toBe(1);
      expect(await waitFor(() => queuedColdStartCount() === 0, 3_000)).toBe(true);

      delete process.env.SPAWN_GATE;
      writeFileSync(gate, "serve");
      expect((await a)?.status).toBe(200);
      // C can use the freed slot; B is never spawned.
      const rc = await send("tok-q3-c", "https://q3-c.sentinelone.net");
      expect(rc.status).toBe(200);
      await rc.text();
      await new Promise((r) => setTimeout(r, 300));
      expect(pids()).toHaveLength(2);
    }, 15_000);
    it("does not evict or spawn for a caller that disconnects while waiting for an evicted child to exit", async () => {
      process.env.MAX_CHILDREN = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.IGNORE_SIGTERM = "1";
      process.env.EXIT_DELAY_MS = "0";

      expect((await post("tok-w-a", "https://w-a.sentinelone.net")).statusCode).toBe(200);
      const [pidA] = pids();
      evictIdleChildren(Date.now() + 120_000);
      // A is retiring (ignores SIGTERM) and still holds the only slot.
      let health = await app.inject({ method: "GET", url: "/health" });
      expect(health.json().tenants).toBe(1);

      const ac = new AbortController();
      const b = send("tok-w-b", "https://w-b.sentinelone.net", ac.signal).catch(() => null);
      await new Promise((r) => setTimeout(r, 300));
      ac.abort();
      await b;

      // Wait past A's SIGKILL and exit.
      expect(await waitFor(() => !alive(pidA!), 4_500)).toBe(true);
      await new Promise((r) => setTimeout(r, 300));
      // B never spawned a child.
      expect(pids()).toHaveLength(1);
      health = await app.inject({ method: "GET", url: "/health" });
      expect(health.json().tenants).toBe(0);
    }, 10_000);
  });
  describe("cold-start queue budget (listening server)", () => {
    let base = "";
    beforeAll(async () => {
      if (!app.server.listening) await app.listen({ host: "127.0.0.1", port: 0 });
      const addr = app.server.address();
      base = "http://127.0.0.1:" + (addr && typeof addr === "object" ? addr.port : 0);
    });

    function send(token: string, baseUrl: string, signal?: AbortSignal) {
      return fetch(base + "/mcp", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "x-s1-api-token": token,
          "x-s1-console-url": baseUrl,
        },
        body: JSON.stringify(INITIALIZE),
        signal,
      });
    }

    async function tenants(): Promise<number> {
      const h = await app.inject({ method: "GET", url: "/health" });
      return h.json().tenants as number;
    }

    function gateFile(name: string): string {
      return join(mkdtempSync(join(root, name)), "gate");
    }

    async function expectRetryable(response: Response) {
      expect(response.status).toBe(503);
      expect(response.headers.get("retry-after")).toBe("5");
      expect(await response.json()).toMatchObject({
        error: { code: -32005, data: { retryable: true, retryAfterSeconds: 5 } },
      });
    }

    it("keeps A warm when D expires while C reserves the only free slot", async () => {
      process.env.MAX_CONCURRENT_SPAWNS = "2";
      process.env.MAX_CHILDREN = "2";
      const url = "https://serial.sentinelone.net";
      expect((await post("a", url)).statusCode).toBe(200);
      const [pid] = pids();
      // Hold C just before spawn. D must wait without reserving or evicting.
      const close = Server.prototype.close;
      let resume: (() => void) | undefined;
      const closing = vi.spyOn(Server.prototype, "close").mockImplementationOnce(function (this: Server, cb) {
        return close.call(this, () => { resume = () => cb?.(); });
      });
      const c = send("c", url);
      try {
        expect(await waitFor(() => !!resume, 1_000)).toBe(true);
        process.env.SPAWN_QUEUE_TIMEOUT_MS = "300";
        const d = send("d", url);
        expect(await waitFor(() => queuedColdStartCount() === 1, 1_000)).toBe(true);
        await expectRetryable(await d);
        expect(pids()).toEqual([pid]);
        expect(markTime(pid!, "sigterm")).toBeUndefined();
      } finally {
        closing.mockRestore();
        resume?.();
      }
      expect((await c).status).toBe(200);
      expect((await post("a", url)).statusCode).toBe(200);
      expect(alive(pid!)).toBe(true);
      expect(pids()).toHaveLength(2);
    });

    it("boots two spawned children in parallel and queues the third", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "2";
      const gate = gateFile("parallel-");
      process.env.SPAWN_GATE = gate;
      const requests = ["a", "b", "c"].map((token) => send(token, "https://parallel.sentinelone.net"));
      try {
        expect(await waitFor(() => pids().length === 2 && queuedColdStartCount() === 1, 2_000)).toBe(true);
      } finally {
        writeFileSync(gate, "serve");
      }
      for (const response of await Promise.all(requests)) expect(response.status).toBe(200);
      expect(pids()).toHaveLength(3);
    });

    it("wakes admission when the last busy request releases its child", async () => {
      process.env.HANG_MODE = "stream";
      const url = "https://busy.sentinelone.net";
      const ac = new AbortController();
      const a = await send("a", url, ac.signal);
      expect(a.status).toBe(200);
      delete process.env.HANG_MODE;
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "1500";
      const b = send("b", url);
      try {
        expect(await waitFor(() => coldStartCallerRecordCount() === 1, 1_000)).toBe(true);
        expect(pids()).toHaveLength(1);
      } finally {
        ac.abort();
      }
      expect((await b).status).toBe(200);
      expect(pids()).toHaveLength(2);
    });

    it("rejects excess live joiners without disturbing queued callers", async () => {
      process.env.MAX_QUEUED_CALLERS_PER_TENANT = "2";
      const gate = gateFile("joiners-");
      process.env.SPAWN_GATE = gate;
      const url = "https://joiners.sentinelone.net";
      const a = send("a", url);
      const waiting: Promise<Response>[] = [];
      try {
        expect(await waitFor(() => pids().length === 1, 2_000)).toBe(true);
        waiting.push(send("b", url), send("b", url));
        expect(await waitFor(() => queuedColdStartCallerCount() === 2, 1_000)).toBe(true);
        await expectRetryable(await send("b", url));
        expect(coldStartCallerRecordCount()).toBe(2);
      } finally {
        writeFileSync(gate, "serve");
      }
      for (const response of await Promise.all([a, ...waiting])) expect(response.status).toBe(200);
      expect(pids()).toHaveLength(2);
    });

    it("caps distinct pending starts but lets callers join a queued tenant", async () => {
      process.env.MAX_CHILDREN = "2";
      process.env.MAX_PENDING_COLD_STARTS = "1";
      const gate = gateFile("cap-");
      process.env.SPAWN_GATE = gate;
      const a = send("a", "https://cap.sentinelone.net");
      try {
        expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);
        const b = send("b", "https://cap.sentinelone.net");
        expect(await waitFor(() => queuedColdStartCount() === 1, 1_000)).toBe(true);
        await expectRetryable(await send("c", "https://cap.sentinelone.net"));
        const joiner = send("b", "https://cap.sentinelone.net");
        expect(await waitFor(() => queuedColdStartCallerCount() === 2, 1_000)).toBe(true);
        expect(queuedColdStartCount()).toBe(1);
        writeFileSync(gate, "serve");
        for (const response of await Promise.all([a, b, joiner])) expect(response.status).toBe(200);
        expect(pids()).toHaveLength(2);
      } finally {
        writeFileSync(gate, "serve");
      }
    });

    it("cancels the replacement when the last caller expires during port allocation", async () => {
      expect((await post("warm", "https://port.sentinelone.net")).statusCode).toBe(200);
      const [pid] = pids();
      const now = performance.now.bind(performance);
      const clock = vi.spyOn(performance, "now");
      const close = Server.prototype.close;
      const portClose = vi.spyOn(Server.prototype, "close").mockImplementationOnce(function (this: Server, cb) {
        clock.mockImplementation(() => now() + 30_000);
        return close.call(this, cb);
      });
      try {
        await expectRetryable(await send("port", "https://port.sentinelone.net"));
        expect(portClose).toHaveBeenCalled();
        expect(alive(pid!)).toBe(false);
        expect(await tenants()).toBe(0);
        expect(pids()).toEqual([pid]);
        expect((await post("port", "https://port.sentinelone.net")).statusCode).toBe(200);
        expect(pids()).toHaveLength(2);
        expect(await tenants()).toBe(1);
      } finally {
        portClose.mockRestore();
        clock.mockRestore();
      }
    });

    it("releases an abandoned permit during an unrelated idle eviction", async () => {
      process.env.IGNORE_SIGTERM = "1";
      const url = "https://abandon.sentinelone.net";
      expect((await post("a", url)).statusCode).toBe(200);
      delete process.env.IGNORE_SIGTERM;
      const [pid] = pids();
      evictIdleChildren(Date.now() + 1_000);
      const ac = new AbortController();
      const received = new Promise<void>((resolve) => {
        app.server.once("request", (req) => req.once("end", () => resolve()));
      });
      const b = send("b", url, ac.signal).catch(() => null);
      await received;
      const c = send("c", url);
      expect(await waitFor(() => queuedColdStartCount() === 1, 1_000)).toBe(true);
      // Give C room alongside A, but no extra spawn permit.
      process.env.MAX_CHILDREN = "2";
      ac.abort();
      await b;
      expect(await waitFor(() => pids().length === 2, 1_000)).toBe(true);
      expect(alive(pid!)).toBe(true);
      expect(await tenants()).toBe(2);
      expect((await c).status).toBe(200);
      expect(await waitFor(() => !alive(pid!), 3_000)).toBe(true);
      expect(await tenants()).toBe(1);
    }, 8_000);

    it("releases aborted caller records while serving the remaining queued caller", async () => {
      process.env.MAX_CHILDREN = "2";
      const gate = gateFile("records-");
      process.env.SPAWN_GATE = gate;
      const url = "https://records.sentinelone.net";
      const a = send("a", url);
      expect(await waitFor(() => pids().length === 1, 2_000)).toBe(true);
      const remaining = send("b", url);
      try {
        expect(await waitFor(() => queuedColdStartCallerCount() === 1, 1_000)).toBe(true);
        for (let i = 0; i < 3; i++) {
          const ac = new AbortController();
          const extra = send("b", url, ac.signal).catch(() => null);
          expect(await waitFor(() => queuedColdStartCallerCount() === 2, 1_000)).toBe(true);
          ac.abort();
          await extra;
          expect(await waitFor(() => coldStartCallerRecordCount() === 1, 1_000)).toBe(true);
        }
      } finally {
        writeFileSync(gate, "serve");
      }
      expect((await a).status).toBe(200);
      expect((await remaining).status).toBe(200);
      expect(pids()).toHaveLength(2);
    });

    it("excludes permit holders from queued callers and wakes admission on cached exit", async () => {
      process.env.MAX_CONCURRENT_SPAWNS = "2";
      process.env.SPAWN_GATE = gateFile("exit-");
      const url = "https://cached-exit.sentinelone.net";
      const a = send("a", url);
      expect(await waitFor(() => pids().length === 1, 2_000)).toBe(true);
      delete process.env.SPAWN_GATE;
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "1500";
      const b = send("b", url);
      try {
        expect(await waitFor(() => coldStartCallerRecordCount() === 1, 1_000)).toBe(true);
        expect(queuedColdStartCallerCount()).toBe(0);
      } finally {
        process.kill(Number(pids()[0]), "SIGKILL");
      }
      expect((await b).status).toBe(200);
      expect((await a).status).toBe(502);
      expect(pids()).toHaveLength(2);
    });

    it("skips the replacement when the last caller aborts after SIGTERM", async () => {
      process.env.EXIT_DELAY_MS = "600";
      const url = "https://replace.sentinelone.net";
      expect((await post("a", url)).statusCode).toBe(200);
      delete process.env.EXIT_DELAY_MS;
      const [pid] = pids();
      const ac = new AbortController();
      const b = send("b", url, ac.signal).catch(() => null);
      expect(await waitFor(() => markTime(pid!, "sigterm") !== undefined, 1_000)).toBe(true);
      ac.abort();
      await b;
      expect(await waitFor(() => coldStartCallerRecordCount() === 0, 400)).toBe(true);
      expect(alive(pid!)).toBe(true);
      expect(await waitFor(async () => (await tenants()) === 0, 2_000)).toBe(true);
      expect(alive(pid!)).toBe(false);
      expect(pids()).toEqual([pid]);
      expect((await send("b", url)).status).toBe(200);
      expect(pids()).toHaveLength(2);
      expect(await tenants()).toBe(1);
    });

    it("charges a failed retained child until exit when SIGKILL is undelivered", async () => {
      process.env.SPAWN_GATE = gateFile("failed-");
      process.env.SPAWN_READY_TIMEOUT_MS = "500";
      const url = "https://failed.sentinelone.net";
      expect((await send("a", url)).status).toBe(502);
      const [pid] = pids();
      delete process.env.SPAWN_GATE;
      process.env.SPAWN_READY_TIMEOUT_MS = "5000";
      const kill = ChildProcess.prototype.kill;
      const signals = vi.spyOn(ChildProcess.prototype, "kill").mockImplementation(function (this: ChildProcess, signal) {
        if (String(this.pid) === pid && signal === "SIGKILL") return false;
        return kill.call(this, signal);
      });
      const b = send("b", url);
      try {
        expect(await waitFor(() => queuedColdStartCount() === 1, 1_000)).toBe(true);
        expect(await waitFor(() => signals.mock.calls.some(([s]) => s === "SIGKILL"), 2_000)).toBe(true);
        expect(alive(pid!)).toBe(true);
        expect(await tenants()).toBe(1);
        expect(coldStartCallerRecordCount()).toBe(1);
        expect(pids()).toHaveLength(1);
      } finally {
        signals.mockRestore();
        if (alive(pid!)) process.kill(Number(pid), "SIGKILL");
      }
      expect((await b).status).toBe(200);
      expect(pids()).toHaveLength(2);
    });

    it("returns 503 when the deadline passes during a failed SIGKILL wait", async () => {
      process.env.IGNORE_SIGTERM = "1";
      const url = "https://kill.sentinelone.net";
      expect((await post("a", url)).statusCode).toBe(200);
      const [pid] = pids();
      const now = performance.now.bind(performance);
      const clock = vi.spyOn(performance, "now");
      const kill = ChildProcess.prototype.kill;
      const signals = vi.spyOn(ChildProcess.prototype, "kill").mockImplementation(function (this: ChildProcess, signal) {
        if (String(this.pid) === pid && signal === "SIGKILL") {
          clock.mockImplementation(() => now() + 30_000);
          return false;
        }
        return kill.call(this, signal);
      });
      try {
        await expectRetryable(await send("b", url));
        expect(signals).toHaveBeenCalledWith("SIGKILL");
        expect(await tenants()).toBe(1);
        expect(pids()).toHaveLength(1);
      } finally {
        signals.mockRestore();
        clock.mockRestore();
        if (alive(pid!)) process.kill(Number(pid), "SIGKILL");
        await waitFor(() => !alive(pid!), 1_000);
      }
    }, 8_000);

    it("does not pin a child when a caller disconnects during handoff to existing.ready", async () => {
      process.env.MAX_CONCURRENT_SPAWNS = "2";
      const gate = gateFile("handoff-");
      process.env.SPAWN_GATE = gate;
      const url = "https://handoff.sentinelone.net";
      const first = send("a", url);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);
      const hash = hashCreds("a", url);
      // Simulate a child appearing between lookup and admission by hiding
      // only the first cache hit. The admission recheck sees the real child.
      const get = Map.prototype.get;
      let hits = 0;
      Map.prototype.get = function (key) {
        const value = get.call(this, key);
        if (key === hash && value?.ready && ++hits === 1) return undefined;
        return value;
      };
      try {
        const ac = new AbortController();
        let closed = false;
        app.server.once("request", (_req, res) => res.once("close", () => { closed = true; }));
        const second = send("a", url, ac.signal).catch(() => null);
        expect(await waitFor(() => hits >= 2, 1_000)).toBe(true);
        ac.abort();
        await second;
        expect(await waitFor(() => closed, 1_000)).toBe(true);
      } finally {
        Map.prototype.get = get;
        writeFileSync(gate, "serve");
      }
      expect((await first).status).toBe(200);
      expect(pids()).toHaveLength(1);
      expect((await post("b", url)).statusCode).toBe(200);
      expect(pids()).toHaveLength(2);
    });

    it("returns 503 + Retry-After when the queue budget runs out, without spawning", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "700";
      const gate = gateFile("budget-");
      process.env.SPAWN_GATE = gate;

      const a = send("tok-b-a", "https://b-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);

      const started = Date.now();
      const rb = await send("tok-b-b", "https://b-b.sentinelone.net");
      expect(rb.status).toBe(503);
      expect(rb.headers.get("retry-after")).toBe("5");
      const body = (await rb.json()) as { error: { code: number; data: { retryable: boolean } } };
      expect(body.error.code).toBe(-32005);
      expect(body.error.data.retryable).toBe(true);
      expect(Date.now() - started).toBeGreaterThanOrEqual(650);
      // B's reservation is gone and no child was started for it.
      expect(await tenants()).toBe(1);
      expect(pids()).toHaveLength(1);

      delete process.env.SPAWN_GATE;
      delete process.env.SPAWN_QUEUE_TIMEOUT_MS;
      writeFileSync(gate, "serve");
      expect((await a)?.status).toBe(200);
      // The permit was not lost: B can start on retry.
      const rb2 = await send("tok-b-b", "https://b-b.sentinelone.net");
      expect(rb2.status).toBe(200);
      await rb2.text();
      expect(pids()).toHaveLength(2);
    }, 15_000);

    it("keeps a warm child when a queued caller disconnects before its start proceeds", async () => {
      process.env.MAX_CHILDREN = "2";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";

      // W is warm and idle.
      expect((await post("tok-w", "https://w.sentinelone.net")).statusCode).toBe(200);
      expect(pids()).toHaveLength(1);

      // A takes the second slot and holds the only cold-start permit.
      const gate = gateFile("reserve-");
      process.env.SPAWN_GATE = gate;
      const a = send("tok-r-a", "https://r-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 2, 3_000)).toBe(true);

      // C queues behind A at capacity, then leaves before admission.
      const ac = new AbortController();
      const c = send("tok-r-c", "https://r-c.sentinelone.net", ac.signal).catch(() => null);
      expect(await waitFor(() => queuedColdStartCount() === 1, 3_000)).toBe(true);
      ac.abort();
      await c;
      expect(await waitFor(() => queuedColdStartCount() === 0, 3_000)).toBe(true);

      delete process.env.SPAWN_GATE;
      writeFileSync(gate, "serve");
      expect((await a)?.status).toBe(200);

      // W was never evicted: its tenant is still served by the same child.
      expect((await post("tok-w", "https://w.sentinelone.net")).statusCode).toBe(200);
      await new Promise((r) => setTimeout(r, 200));
      expect(pids()).toHaveLength(2);
    }, 15_000);

    it("keeps the queued start for a joiner after the creating caller exhausts its budget", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "1500";
      const gate = gateFile("detach-");
      process.env.SPAWN_GATE = gate;

      const a = send("tok-d-a", "https://d-a.sentinelone.net").catch(() => null);
      expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);

      const b1 = send("tok-d-b", "https://d-b.sentinelone.net").catch(() => null);
      expect(await waitFor(() => queuedColdStartCount() === 1, 3_000)).toBe(true);
      // B2 joins B's queued start with a fresh budget of its own.
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "20000";
      const b2 = send("tok-d-b", "https://d-b.sentinelone.net").catch(() => null);
      const r1 = await b1;
      expect(r1?.status).toBe(503);
      // B1 gave up, but B2 still needs the start: it stays queued.
      expect(queuedColdStartCount()).toBe(1);

      delete process.env.SPAWN_GATE;
      writeFileSync(gate, "serve");
      expect((await a)?.status).toBe(200);
      const r2 = await b2;
      expect(r2?.status).toBe(200);
      await r2?.text().catch(() => "");
      await new Promise((r) => setTimeout(r, 200));
      // Exactly one child was started for B.
      expect(pids()).toHaveLength(2);
      expect(await tenants()).toBe(2);
    }, 15_000);
  });
  describe("review 6412122755 follow-ups", () => {
    let base = "";
    beforeAll(async () => {
      if (!app.server.listening) await app.listen({ host: "127.0.0.1", port: 0 });
      const addr = app.server.address();
      base = "http://127.0.0.1:" + (addr && typeof addr === "object" ? addr.port : 0);
    });

    function send(token: string, baseUrl: string) {
      return fetch(base + "/mcp", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          "x-s1-api-token": token,
          "x-s1-console-url": baseUrl,
        },
        body: JSON.stringify(INITIALIZE),
      });
    }

    function gateFile(name: string): string {
      return join(mkdtempSync(join(root, name)), "gate");
    }

    let childrenNow: () => Promise<number> = async () => -1;
    beforeAll(async () => {
      childrenNow = async () => {
        const h = await app.inject({ method: "GET", url: "/health" });
        return h.json().tenants as number;
      };
    });

    it("keeps a newer start's queue entry when an older start for the same tenant fails", async () => {
      process.env.MAX_CHILDREN = "3";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      const gate = gateFile("owned-");
      const url = "https://own.sentinelone.net";
      // Hold T1's readiness probe so the window between exit and failure
      // is deterministic even when the test runner is busy.
      const fetchReal = globalThis.fetch;
      let releaseProbe!: () => void;
      const probe = new Promise<void>((resolve) => { releaseProbe = resolve; });
      const requests = vi.spyOn(globalThis, "fetch").mockImplementation(async (input, init) => {
        if (String(init?.body).includes('"method":"ping"')) await probe;
        return fetchReal(input, init);
      });
      try {
        process.env.EXIT_BEFORE_READY_MS = "100";
        const t1 = send("tok-own", url);
        expect(await waitFor(() => pids().length === 1, 3_000)).toBe(true);
        delete process.env.EXIT_BEFORE_READY_MS;
        process.env.SPAWN_GATE = gate;
        const g = send("tok-g", url);
        expect(await waitFor(() => queuedColdStartCount() === 1, 1_000)).toBe(true);
        expect(await waitFor(async () => (await childrenNow()) === 0, 3_000)).toBe(true);

        const t2 = send("tok-own", url);
        expect(await waitFor(() => queuedColdStartCount() === 2, 1_000)).toBe(true);
        releaseProbe();
        expect((await t1).status).toBe(502);
        expect(await waitFor(() => pids().length === 2, 3_000)).toBe(true);
        // G holds the permit. S2 must still own the queue entry after S1 failed.
        const t3 = send("tok-own", url);
        expect(await waitFor(
          () => queuedColdStartCount() === 1 && queuedColdStartCallerCount() === 2,
          1_000,
        )).toBe(true);
        writeFileSync(gate, "serve");
        for (const response of await Promise.all([g, t2, t3])) expect(response.status).toBe(200);
        expect(pids()).toHaveLength(3);
      } finally {
        delete process.env.EXIT_BEFORE_READY_MS;
        requests.mockRestore();
        releaseProbe();
        writeFileSync(gate, "serve");
      }
    }, 15_000);

    it("rejects a caller whose budget ran out before its timer fired, without evicting a warm child", async () => {
      process.env.MAX_CHILDREN = "1";
      process.env.MAX_CONCURRENT_SPAWNS = "1";
      process.env.IDLE_EVICT_MS = "60000";
      process.env.SPAWN_DELAY_MS = "0";
      process.env.SPAWN_QUEUE_TIMEOUT_MS = "20000";
      process.env.SPAWN_READY_TIMEOUT_MS = "60000";
      const realNow = performance.now.bind(performance);
      let offset = 0;
      const clock = vi.spyOn(performance, "now").mockImplementation(() => realNow() + offset);
      try {
        // A is warm and idle, and holds the only slot.
        expect((await post("tok-exp-a", "https://exp-a.sentinelone.net")).statusCode).toBe(200);
        expect(pids()).toHaveLength(1);

        // P holds the only permit while booting behind the gate.
        process.env.MAX_CHILDREN = "2";
        const gate = gateFile("expired-");
        process.env.SPAWN_GATE = gate;
        const p = send("tok-exp-p", "https://exp-p.sentinelone.net");
        expect(await waitFor(() => pids().length === 2, 3_000)).toBe(true);
        process.env.MAX_CHILDREN = "1";

        // B queues behind P; then the clock jumps past B's deadline while B's
        // timer callback has not run.
        const b = send("tok-exp-b", "https://exp-b.sentinelone.net");
        expect(await waitFor(() => queuedColdStartCount() === 1, 3_000)).toBe(true);
        const started = realNow();
        offset = 30_000;

        // P finishes and releases the permit, so B is admitted before its timer.
        delete process.env.SPAWN_GATE;
        writeFileSync(gate, "serve");
        expect((await p).status).toBe(200);
        const rb = await b;
        expect(realNow() - started).toBeLessThan(5_000);
        expect(rb.status).toBe(503);
        expect(rb.headers.get("retry-after")).toBe("5");
        const body = (await rb.json()) as { error: { code: number; data: { retryable: boolean } } };
        expect(body.error.code).toBe(-32005);
        expect(body.error.data.retryable).toBe(true);

        // B neither spawned nor evicted A.
        offset = 0;
        expect(pids()).toHaveLength(2);
        expect((await post("tok-exp-a", "https://exp-a.sentinelone.net")).statusCode).toBe(200);
        expect(pids()).toHaveLength(2);
      } finally {
        clock.mockRestore();
      }
    }, 15_000);
  });

  it("computes cgroup-aware default MAX_CHILDREN", async () => {
    const { computeDefaultMaxChildren } = await import("../app.js");
    const MiB = 1024 * 1024;
    expect(computeDefaultMaxChildren(512 * MiB)).toBe(2);
    expect(computeDefaultMaxChildren(1024 * MiB)).toBe(4);
    expect(computeDefaultMaxChildren(2048 * MiB)).toBe(10);
    expect(computeDefaultMaxChildren(256 * MiB)).toBe(1);
    expect(computeDefaultMaxChildren(null)).toBe(50);
    expect(computeDefaultMaxChildren(2 ** 62)).toBe(50);
  });
});
