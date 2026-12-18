import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { FastifyInstance } from "fastify";

// Env is read when a child is spawned or evicted, not at import, so this file
// can load alongside the other route tests.
process.env.MAX_CHILDREN = "1";
process.env.IDLE_EVICT_MS = "0";
process.env.SPAWN_READY_TIMEOUT_MS = "5000";
process.env.SPAWN_DELAY_MS = "150";

const root = mkdtempSync(join(tmpdir(), "s1-cache-"));
const python = join(root, "fake-python.mjs");
const spawnLog = join(root, "spawns.log");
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
const delay = Number(process.env.SPAWN_DELAY_MS || 0);
function start(mode) {
  if (mode === "fail") {
    process.exit(1);
    return;
  }
  http.createServer((_req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: null, result: { ok: true } }));
  }).listen(port, "127.0.0.1");
}
if (process.env.SPAWN_GATE) {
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

  beforeAll(async () => {
    const mod = await import("../app.js");
    evictIdleChildren = mod.evictIdleChildren;
    shutdownChildren = mod.shutdownChildren;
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
  });

  afterEach(async () => {
    process.env.IDLE_EVICT_MS = "0";
    await new Promise((r) => setTimeout(r, 10));
    evictIdleChildren();
    await new Promise((r) => setTimeout(r, 30));
    writeFileSync(spawnLog, "");
  });

  afterAll(async () => {
    shutdownChildren("test");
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
    const health = await app.inject({ method: "GET", url: "/health" });
    expect(health.json().tenants).toBe(0);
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

  it("counts an in-flight spawn toward MAX_CHILDREN", async () => {
    const [a, b] = await Promise.all([
      post("tok-a", "https://a.sentinelone.net"),
      post("tok-b", "https://b.sentinelone.net"),
    ]);
    const statuses = [a.statusCode, b.statusCode].sort((x, y) => x - y);
    expect(statuses).toEqual([200, 502]);
    const failed = a.statusCode === 502 ? a : b;
    expect(failed.json().error.code).toBe(-32002);
    expect(failed.json().error.message).toContain("capacity limit");
    expect(pids()).toHaveLength(1);
  });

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

  it("serializes cold spawns when MAX_CONCURRENT_SPAWNS is 1", async () => {
    process.env.MAX_CHILDREN = "2";
    process.env.MAX_CONCURRENT_SPAWNS = "1";
    process.env.SPAWN_DELAY_MS = "150";
    process.env.IDLE_EVICT_MS = "60000";

    const t0 = Date.now();
    const [a, b] = await Promise.all([
      post("tok-ser-a", "https://ser-a.sentinelone.net"),
      post("tok-ser-b", "https://ser-b.sentinelone.net"),
    ]);
    const elapsed = Date.now() - t0;
    expect(a.statusCode).toBe(200);
    expect(b.statusCode).toBe(200);
    expect(pids()).toHaveLength(2);
    // Serialized 150ms + 150ms spawns take >= 250ms total.
    expect(elapsed).toBeGreaterThanOrEqual(250);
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
