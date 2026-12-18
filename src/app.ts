/**
 * Multitenant Streamable HTTP wrapper for sentinel-one/purple-mcp.
 *
 * Why this exists:
 *   purple-mcp natively supports `--mode streamable-http`, but it's a
 *   single-tenant process: credentials are read from PURPLEMCP_CONSOLE_TOKEN
 *   and PURPLEMCP_CONSOLE_BASE_URL at startup. Our MCP gateway forwards
 *   per-tenant credentials as HTTP headers on every request, so we need a
 *   thin shim in front of purple-mcp that translates request headers into
 *   per-tenant child processes.
 *
 * Strategy:
 *   - Listen with `POST /mcp` and `GET /health`. A configured
 *     CONDUIT_S2S_SECRET honors MCP_HTTP_HOST (unset keeps 0.0.0.0). With no
 *     secret, startup refuses unless MCP_ALLOW_INSECURE_DEV=1, which binds
 *     127.0.0.1 only.
 *   - For each /mcp request, read X-S1-API-Token / X-S1-Console-URL
 *     (legacy x-purplemcp-token / x-purplemcp-base-url still accepted).
 *   - Look up (or lazily spawn) a purple-mcp child for that tenant on a
 *     private loopback port. Children are cached in-memory keyed by a hash
 *     of the credentials.
 *   - Bound concurrent tenant children to fit container memory (cgroup-aware
 *     default for MAX_CHILDREN), evicting the least-recently-used idle child
 *     (inFlight === 0) when at capacity and waiting for it to exit before
 *     spawning a replacement.
 *   - Serialize cold spawns (MAX_CONCURRENT_SPAWNS, default 1) so bursts of
 *     distinct tenants do not saturate small CPU budgets (e.g. 0.25 vCPU)
 *     and push child startups past SPAWN_READY_TIMEOUT_MS.
 *   - Proxy the request body + content-type + accept headers to the child's
 *     own /mcp endpoint, stream the response back to the caller.
 *   - Evict idle children after IDLE_EVICT_MS to bound memory.
 *
 * This intentionally does NOT try to multiplex JSON-RPC requests across
 * tenants on a shared process — purple-mcp's auth is per-process, so
 * isolation has to be at the process boundary.
 */

import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer } from "node:net";
import Fastify, { type FastifyInstance } from "fastify";
import { readTenantCredentials } from "./credentials.js";
import { verifyS2sHeader, S2S_HEADER } from "./s2s-verify.js";
import {
  INSECURE_DEV_WARNING,
  rejectPlaceholderSecret,
  resolveBindHost,
  resolveS2sSecret,
} from "./s2s-startup.js";
import { hashCreds } from "./tenant-key.js";

const PORT = Number(process.env.PORT ?? 8080);
const PURPLE_MCP_DIR = process.env.PURPLE_MCP_DIR ?? "/opt/purple-mcp";

const DEFAULT_MAX_CHILDREN = 50;
// Empirical footprint on Python 3.14 + Node 22: Node wrapper ~80-100 MiB RSS,
// each purple-mcp child ~160-175 MiB RSS. Reserve 140 MiB for the wrapper/OS
// and budget 180 MiB per child so a 0.5Gi (512 MiB) container defaults to 2
// children (~396 MiB) instead of spawning a 3rd (~556 MiB) and OOM-thrashing.
const WRAPPER_MEMORY_RESERVE_BYTES = 140 * 1024 * 1024;
const PER_CHILD_MEMORY_BYTES = 180 * 1024 * 1024;
const CGROUP_UNLIMITED_THRESHOLD = 2 ** 50; // ~1 PiB; cgroup v1 reports ~2^63 when unlimited

/**
 * Compute the default MAX_CHILDREN cap for a container memory limit.
 * Returns 50 when memory is unlimited (null / host / large VM).
 */
export function computeDefaultMaxChildren(memoryLimitBytes: number | null): number {
  if (
    memoryLimitBytes == null ||
    !Number.isFinite(memoryLimitBytes) ||
    memoryLimitBytes <= 0 ||
    memoryLimitBytes >= CGROUP_UNLIMITED_THRESHOLD
  ) {
    return DEFAULT_MAX_CHILDREN;
  }
  const available = memoryLimitBytes - WRAPPER_MEMORY_RESERVE_BYTES;
  const fit = Math.floor(available / PER_CHILD_MEMORY_BYTES);
  return Math.min(DEFAULT_MAX_CHILDREN, Math.max(1, fit));
}

function readCgroupMemoryLimitBytes(): number | null {
  for (const path of ["/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"]) {
    try {
      const raw = readFileSync(path, "utf8").trim();
      if (!raw || raw === "max") continue;
      const n = Number(raw);
      if (Number.isFinite(n) && n > 0 && n < CGROUP_UNLIMITED_THRESHOLD) {
        return n;
      }
    } catch (err) {
      // A missing file is expected off Linux or on the other cgroup version.
      // Anything else (e.g. EACCES) is unexpected: log it, without credentials.
      const code = (err as NodeJS.ErrnoException).code;
      if (code !== "ENOENT" && code !== "ENOTDIR") {
        process.stderr.write(
          `[s1] could not read cgroup memory limit from ${path} (${code ?? String(err)}); using default MAX_CHILDREN ${DEFAULT_MAX_CHILDREN} unless MAX_CHILDREN is set\n`,
        );
      }
    }
  }
  return null;
}

const detectedDefaultMaxChildren = computeDefaultMaxChildren(readCgroupMemoryLimitBytes());

// Keep a spawned purple-mcp child warm for 60 min by default. The child has a
// heavy (~10s+) cold start (pandas/fastmcp/uvicorn imports), and the gateway
// enforces a short per-vendor tool-fetch timeout — so an aggressive idle evict
// makes the first call after each gap pay that cold start and risk a gateway
// timeout. A longer TTL keeps steady-state traffic on a warm child.
function idleEvictMs(): number {
  return Number(process.env.IDLE_EVICT_MS ?? 60 * 60 * 1000); // 60 min
}

// Hard cap on distinct concurrent tenant children. When unset or invalid,
// defaults to a cgroup-memory-aware cap (2 on 0.5Gi, 4 on 1Gi, up to 50 on
// large/unlimited hosts). When at capacity, an idle booted child (inFlight === 0)
// is evicted LRU and waited on to exit before spawning the replacement; if all
// children are still starting or actively serving requests, the new tenant is
// rejected with 502 rather than killing an in-flight request.
function maxChildren(): number {
  const raw = process.env.MAX_CHILDREN;
  if (raw == null || raw.trim() === "") return detectedDefaultMaxChildren;
  const n = Number(raw);
  // A non-numeric or non-positive value must not disable the cap. `NaN >= n`
  // is false, which would let every new tenant through.
  if (!Number.isInteger(n) || n < 1) return detectedDefaultMaxChildren;
  return n;
}

// Upper bound on one proxied request to a purple-mcp child, from sending the
// request until its response body has fully streamed back. Without it, a child
// that never answers (or a client that stops reading a stream) keeps the
// request's inFlight count above zero, so the child can never be evicted and,
// with the small cgroup-derived cap, pins a tenant slot.
const DEFAULT_UPSTREAM_TIMEOUT_MS = 120_000;
function upstreamTimeoutMs(): number {
  const raw = process.env.UPSTREAM_TIMEOUT_MS;
  if (raw == null || raw.trim() === "") return DEFAULT_UPSTREAM_TIMEOUT_MS;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) return DEFAULT_UPSTREAM_TIMEOUT_MS;
  return n;
}

function maxConcurrentSpawns(): number {
  const raw = process.env.MAX_CONCURRENT_SPAWNS;
  if (raw == null || raw.trim() === "") return 1;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) return 1;
  return n;
}

export const LISTEN_PORT = PORT;

interface TenantChild {
  port: number;
  /** Null until the process has been spawned. */
  proc: ChildProcess | null;
  /** True once the child is accepting HTTP. Idle eviction skips earlier states. */
  booted: boolean;
  /** Active /mcp requests currently using or awaiting this child. */
  inFlight: number;
  /** Resolves once the child is accepting HTTP, rejects if the spawn fails. */
  ready: Promise<void>;
  lastUsed: number;
  credHash: string;
}

const children = new Map<string, TenantChild>();
/**
 * Evicted children that have been signalled but whose exit is not yet
 * observed. They keep counting toward MAX_CHILDREN (they still hold memory)
 * until their 'exit' event fires.
 */
const retiring = new Set<TenantChild>();
/** Slots charged against MAX_CHILDREN: cached children plus retiring ones. */
function occupiedSlots(): number {
  return children.size + retiring.size;
}
/** Set by shutdown so a spawn still in allocatePort does not outlive the process. */
let shuttingDown = false;

/** Interpreter + cwd resolved per spawn so tests can point at a missing binary. */
function resolvePurpleMcpLaunch(): { python: string; cwd: string } {
  const cwd = process.env.PURPLE_MCP_DIR ?? PURPLE_MCP_DIR;
  const python = process.env.PURPLE_MCP_PYTHON ?? `${cwd}/.venv/bin/python`;
  return { python, cwd };
}

function spawnReadyTimeoutMs(): number {
  const raw = process.env.SPAWN_READY_TIMEOUT_MS;
  if (raw == null || raw.trim() === "") return 90_000;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) return 90_000;
  return n;
}

/** Allocate a free TCP port on 127.0.0.1 by binding ephemeral and reading it back. */
function allocatePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      if (addr && typeof addr === "object") {
        const p = addr.port;
        srv.close(() => resolve(p));
      } else {
        srv.close(() => reject(new Error("Could not allocate port")));
      }
    });
  });
}

/**
 * Wait until child's HTTP server is accepting connections on /mcp (or /).
 *
 * `getSpawnError` lets the caller surface a child spawn failure (e.g. ENOENT
 * when the interpreter path is missing) so we fail fast with the real error
 * instead of polling a dead port until the full timeout elapses.
 */
async function waitForReady(
  port: number,
  timeoutMs: number,
  getSpawnError?: () => Error | null,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  const url = `http://127.0.0.1:${port}/mcp`;
  while (Date.now() < deadline) {
    const spawnErr = getSpawnError?.();
    if (spawnErr) throw spawnErr;
    try {
      // Any HTTP response (even 4xx) means the server is up.
      const res = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json", accept: "application/json, text/event-stream" },
        body: JSON.stringify({ jsonrpc: "2.0", id: "ping", method: "ping" }),
        signal: AbortSignal.timeout(2000),
      });
      await res.body?.cancel().catch((err: unknown) => {
        process.stderr.write(`[s1] readiness probe body cancel failed on port ${port}: ${err}\n`);
      });
      // 2xx, 4xx, 405, etc. all mean it's listening
      if (res.status > 0) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error(`purple-mcp child did not become ready within ${timeoutMs}ms`);
}

/** Drop the cache entry only when it still points at this child. */
function forgetChild(credHash: string, child: TenantChild): void {
  if (children.get(credHash) === child) children.delete(credHash);
}

/**
 * Signal a child. Returns true if the process is already gone or the signal
 * was delivered. `kill()` returns false (and sometimes throws) when the
 * signal was not delivered; callers must not drop tracking in that case
 * unless the spawn itself has already failed.
 */
function signalChild(child: TenantChild, signal: NodeJS.Signals): boolean {
  const proc = child.proc;
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return true;
  try {
    const delivered = proc.kill(signal);
    if (!delivered) {
      process.stderr.write(`[s1:${child.credHash}] ${signal} was not delivered\n`);
    }
    return delivered;
  } catch (err) {
    process.stderr.write(`[s1:${child.credHash}] ${signal} failed: ${err}\n`);
    return false;
  }
}

/**
 * Terminate a child and wait for it to exit so its RSS (~160 MiB) is released
 * back to the OS before a replacement child allocates memory.
 * Returns true only once the exit is observed (or the process never started).
 */
async function terminateAndWait(child: TenantChild, graceMs = 2_000): Promise<boolean> {
  const proc = child.proc;
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return true;

  const waitExit = (ms: number): Promise<boolean> =>
    new Promise((resolve) => {
      if (proc.exitCode !== null || proc.signalCode !== null) {
        resolve(true);
        return;
      }
      const onExit = () => {
        clearTimeout(timer);
        resolve(true);
      };
      const timer = setTimeout(() => {
        proc.off("exit", onExit);
        resolve(false);
      }, ms);
      timer.unref();
      proc.once("exit", onExit);
    });

  signalChild(child, "SIGTERM");
  if (await waitExit(graceMs)) return true;
  signalChild(child, "SIGKILL");
  return waitExit(1_000);
}

/** Keep a retiring child charged against the cap until it has exited. */
function watchRetiringExit(child: TenantChild): void {
  const proc = child.proc;
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return;
  retiring.add(child);
  proc.once("exit", () => retiring.delete(child));
  if (proc.exitCode !== null || proc.signalCode !== null) retiring.delete(child);
}

/**
 * Finish retiring an evicted child the way capacity eviction does: SIGTERM,
 * grace, SIGKILL, wait. A child that still has not exited keeps its slot
 * charged and is sent SIGKILL again periodically until its exit is observed,
 * so a sweep-evicted child that ignores SIGTERM cannot hold a slot forever.
 */
const RETIRING_REKILL_MS = 5_000;
function retireChild(child: TenantChild): void {
  watchRetiringExit(child);
  if (!retiring.has(child)) return;
  void terminateAndWait(child).then((exited) => {
    if (exited || !retiring.has(child)) return;
    process.stderr.write(
      `[s1:${child.credHash}] evicted child still alive after SIGKILL; retrying SIGKILL every ${RETIRING_REKILL_MS}ms\n`,
    );
    keepKillingUntilExit(child);
  });
}

/** Re-send SIGKILL every RETIRING_REKILL_MS until the retiring child exits. */
function keepKillingUntilExit(child: TenantChild): void {
  const timer = setInterval(() => {
    if (!retiring.has(child)) {
      clearInterval(timer);
      return;
    }
    signalChild(child, "SIGKILL");
  }, RETIRING_REKILL_MS);
  timer.unref();
}

/** Bounded wait for evicted children whose exit is not yet observed. */
const RETIRING_WAIT_MS = 3_000;

/** Resolve when any retiring child exits, or after ms. */
function waitForAnyRetiringExit(ms: number): Promise<void> {
  return new Promise((resolve) => {
    const procs = [...retiring].map((c) => c.proc).filter((p): p is ChildProcess => !!p);
    const done = () => {
      clearTimeout(timer);
      for (const p of procs) p.off("exit", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    timer.unref();
    for (const p of procs) p.once("exit", done);
  });
}

function findLruIdleChild(): TenantChild | null {
  let victim: TenantChild | null = null;
  for (const child of children.values()) {
    if (!child.booted || child.inFlight > 0) continue;
    if (!victim || child.lastUsed < victim.lastUsed) {
      victim = child;
    }
  }
  return victim;
}

function deferredReady(): {
  promise: Promise<void>;
  resolve: () => void;
  reject: (err: unknown) => void;
} {
  let resolve!: () => void;
  let reject!: (err: unknown) => void;
  const promise = new Promise<void>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  // The spawning request observes failure via its own try/catch. This handler
  // covers the case where no second caller is awaiting `ready`.
  promise.catch(() => {});
  return { promise, resolve, reject };
}

/**
 * Look up or spawn a tenant child and increment `child.inFlight` for the
 * caller. Callers MUST decrement `child.inFlight` once their request finishes.
 */
// ---------------------------------------------------------------------------
// Cold-start admission.
//
// Every cold start (a request whose tenant has no cached child) goes through
// one FIFO queue. A queued start holds no slot, evicts nothing and starts no
// process. Only when it holds a cold-start permit does it decide admission:
// wait briefly for retiring children, check capacity, evict the LRU idle child
// if needed and wait for it to exit, then launch. Those steps run one at a
// time per permit, so there are no reservations to reconcile.
//
// Each caller carries its own wait deadline (SPAWN_QUEUE_TIMEOUT_MS) that
// covers only the time before its tenant's child is launched. A caller whose
// deadline passes while waiting gets a retryable 503. A queued start that no
// caller needs any more leaves the queue without doing anything.
// ---------------------------------------------------------------------------

interface StartCaller {
  deadline: number;
  gone: () => boolean;
  /** Set once this caller stopped waiting (answered, timed out or gone). */
  done: boolean;
  resolve: (child: TenantChild) => void;
  reject: (err: unknown) => void;
  timer?: NodeJS.Timeout;
  signal?: AbortSignal;
  onAbort?: () => void;
}

interface ColdStart {
  credHash: string;
  token: string;
  baseUrl: string;
  callers: Set<StartCaller>;
  /** The placeholder cached while this start holds a permit and launches. */
  child: TenantChild | null;
  launched: boolean;
  settled: boolean;
  queued: boolean;
}

const coldStartQueue: ColdStart[] = [];
const queuedStarts = new Map<string, ColdStart>();
let activeStarts = 0;

class SpawnCancelledError extends Error {
  constructor() {
    super("client disconnected before its purple-mcp child was started");
  }
}

/**
 * Budget for the time one request may spend waiting before its tenant's
 * child is launched: waiting in the cold-start queue plus waiting for
 * evicted children to exit. When it runs out the caller gets 503 +
 * Retry-After. Default 20 s: Conduit gives SentinelOne tool calls 90 s
 * (toolCallTimeoutMs), and a normal purple-mcp cold start takes a few
 * seconds, so queue wait plus startup stays well inside the deadline.
 * Values above the 60 s maximum are clamped to it.
 */
const DEFAULT_SPAWN_QUEUE_TIMEOUT_MS = 20_000;
const MAX_SPAWN_QUEUE_TIMEOUT_MS = 60_000;
function spawnQueueTimeoutMs(): number {
  const raw = process.env.SPAWN_QUEUE_TIMEOUT_MS;
  if (raw == null || raw.trim() === "") return DEFAULT_SPAWN_QUEUE_TIMEOUT_MS;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 1) return DEFAULT_SPAWN_QUEUE_TIMEOUT_MS;
  return Math.min(n, MAX_SPAWN_QUEUE_TIMEOUT_MS);
}

class SpawnQueueTimeoutError extends Error {
  constructor(waitedMs: number) {
    super(
      "SentinelOne MCP server is busy starting other tenants (waited " + waitedMs + " ms); retry shortly",
    );
  }
}

/**
 * Reject callers whose deadline has passed even if their timer callback has
 * not run yet, so an expired caller never shares a launch or eviction.
 */
function expireOverdueCallers(start: ColdStart): void {
  if (start.launched) return;
  const now = Date.now();
  for (const caller of start.callers) {
    if (caller.done || caller.deadline > now) continue;
    finishCaller(caller);
    caller.reject(new SpawnQueueTimeoutError(spawnQueueTimeoutMs()));
  }
}

function liveCallers(start: ColdStart): StartCaller[] {
  return [...start.callers].filter((c) => !c.done && !c.gone());
}

function finishCaller(caller: StartCaller): void {
  caller.done = true;
  if (caller.timer) clearTimeout(caller.timer);
  if (caller.signal && caller.onAbort) caller.signal.removeEventListener("abort", caller.onAbort);
}

function resolveStart(start: ColdStart, child: TenantChild): void {
  start.settled = true;
  if (queuedStarts.get(start.credHash) === start) queuedStarts.delete(start.credHash);
  for (const caller of start.callers) {
    if (caller.done) continue;
    finishCaller(caller);
    child.inFlight++;
    caller.resolve(child);
  }
}

function rejectStart(start: ColdStart, err: unknown): void {
  start.settled = true;
  if (queuedStarts.get(start.credHash) === start) queuedStarts.delete(start.credHash);
  for (const caller of start.callers) {
    if (caller.done) continue;
    finishCaller(caller);
    caller.reject(err);
  }
}

/** A waiting caller left or ran out of budget. Drop the start if nobody needs it. */
function callerStoppedWaiting(start: ColdStart): void {
  if (start.settled || start.launched) return;
  if (liveCallers(start).length > 0) return;
  if (start.queued) {
    const i = coldStartQueue.indexOf(start);
    if (i >= 0) coldStartQueue.splice(i, 1);
    start.queued = false;
    rejectStart(start, new SpawnCancelledError());
  }
  // If the start holds a permit, the admission steps notice and stop before
  // launching (see runColdStart).
}

function addCaller(
  start: ColdStart,
  callerGone?: () => boolean,
  signal?: AbortSignal,
): Promise<TenantChild> {
  return new Promise<TenantChild>((resolve, reject) => {
    const budget = spawnQueueTimeoutMs();
    const caller: StartCaller = {
      deadline: Date.now() + budget,
      gone: () => !!callerGone?.() || !!signal?.aborted,
      done: false,
      resolve,
      reject,
      signal,
    };
    start.callers.add(caller);
    const stop = (err: unknown) => {
      if (caller.done) return;
      finishCaller(caller);
      reject(err);
      callerStoppedWaiting(start);
    };
    caller.timer = setTimeout(() => {
      // The budget covers only the wait before launch.
      if (start.launched) return;
      stop(new SpawnQueueTimeoutError(budget));
    }, budget);
    caller.timer.unref();
    caller.onAbort = () => stop(new SpawnCancelledError());
    if (signal) {
      if (signal.aborted) caller.onAbort();
      else signal.addEventListener("abort", caller.onAbort, { once: true });
    }
  });
}

function pumpColdStarts(): void {
  while (activeStarts < maxConcurrentSpawns() && coldStartQueue.length > 0) {
    const start = coldStartQueue.shift()!;
    start.queued = false;
    if (start.settled) continue;
    if (liveCallers(start).length === 0) {
      rejectStart(start, new SpawnCancelledError());
      continue;
    }
    activeStarts++;
    void runColdStart(start).then((release) => {
      if (!release) return; // a retained child keeps the permit
      activeStarts--;
      pumpColdStarts();
    });
  }
}

/** Resolve when any retiring child exits, or after ms. */
async function waitForRetiringOrDeadline(start: ColdStart, maxMs: number): Promise<void> {
  const latest = Math.max(...liveCallers(start).map((c) => c.deadline), Date.now());
  const ms = Math.max(1, Math.min(maxMs, latest - Date.now()));
  await waitForAnyRetiringExit(ms);
}

/**
 * Hand this start's waiting callers a child that another start cached for the
 * same tenant. Deadlines are checked before the handoff; each caller then gets
 * the child only once it is ready, with inFlight already counted so the child
 * stays protected from eviction until the caller's handler releases it.
 */
async function adoptExisting(
  start: ColdStart,
  existing: TenantChild,
  releasePermit: boolean,
): Promise<boolean> {
  expireOverdueCallers(start);
  if (liveCallers(start).length === 0) {
    rejectStart(start, new SpawnCancelledError());
    return releasePermit;
  }
  if (queuedStarts.get(start.credHash) === start) queuedStarts.delete(start.credHash);
  start.launched = true;
  const callers = liveCallers(start);
  start.settled = true;
  try {
    await existing.ready;
  } catch (err) {
    for (const c of callers) {
      finishCaller(c);
      c.reject(err);
    }
    return releasePermit;
  }
  for (const c of callers) {
    finishCaller(c);
    existing.inFlight++;
    c.resolve(existing);
  }
  return releasePermit;
}

/**
 * Hold the permit through admission, eviction and startup. Returns once the
 * child is ready or the start has failed; a child kept after its first ready
 * timeout keeps the permit until the follow-up wait ends.
 */
async function runColdStart(start: ColdStart): Promise<boolean> {
  const { credHash } = start;
  const max = maxChildren();
  let releasePermit = true;
  let starting: TenantChild | null = null;
  try {
    // Admission: a caller whose budget ran out before its timer fired is not live.
    expireOverdueCallers(start);
    if (liveCallers(start).length === 0) {
      rejectStart(start, new SpawnCancelledError());
      return releasePermit;
    }
    // Another child for this tenant may have appeared meanwhile.
    const existing = children.get(credHash);
    if (existing) {
      // Handoff: check deadlines before the start counts as launched.
      expireOverdueCallers(start);
      if (liveCallers(start).length === 0) {
        rejectStart(start, new SpawnCancelledError());
        return releasePermit;
      }
      return adoptExisting(start, existing, releasePermit);
    }

    // Wait for retiring children to exit, bounded by RETIRING_WAIT_MS and by
    // the waiting callers' deadlines.
    const retireDeadline = Date.now() + RETIRING_WAIT_MS;
    while (
      retiring.size > 0 &&
      occupiedSlots() >= max &&
      liveCallers(start).length > 0 &&
      Date.now() < retireDeadline &&
      liveCallers(start).some((c) => c.deadline > Date.now())
    ) {
      await waitForRetiringOrDeadline(start, retireDeadline - Date.now());
    }
    expireOverdueCallers(start);
    if (liveCallers(start).length === 0) {
      rejectStart(start, new SpawnCancelledError());
      return releasePermit;
    }
    // With parallel permits another start for this tenant may have cached a
    // child while this one waited. Never overwrite it.
    if (children.has(credHash)) return adoptExisting(start, children.get(credHash)!, releasePermit);
    if (
      retiring.size > 0 &&
      occupiedSlots() >= max &&
      !liveCallers(start).some((c) => c.deadline > Date.now())
    ) {
      rejectStart(start, new SpawnQueueTimeoutError(spawnQueueTimeoutMs()));
      return releasePermit;
    }

    // Do not evict a warm child for callers whose budget has already run out.
    expireOverdueCallers(start);
    if (liveCallers(start).length === 0) {
      rejectStart(start, new SpawnCancelledError());
      return releasePermit;
    }
    let victim: TenantChild | null = null;
    if (occupiedSlots() >= max) {
      // Retiring children still hold slots: don't evict a warm child on top.
      victim = retiring.size > 0 ? null : findLruIdleChild();
      if (!victim) {
        throw new Error(
          "Tenant capacity limit reached (" + max + " concurrent SentinelOne tenants); try again shortly",
        );
      }
    }

    const pending = deferredReady();
    starting = {
      port: 0,
      proc: null,
      booted: false,
      inFlight: 0,
      ready: pending.promise,
      lastUsed: Date.now(),
      credHash,
    };
    // Reserve the slot synchronously, without overwriting a child that another
    // start for this tenant cached in the meantime.
    if (children.has(credHash)) return adoptExisting(start, children.get(credHash)!, releasePermit);
    children.set(credHash, starting);
    start.child = starting;

    if (victim) {
      process.stderr.write(
        "[s1:" + victim.credHash + "] evicting LRU idle child to make room for " + credHash + "\n",
      );
      forgetChild(victim.credHash, victim);
      watchRetiringExit(victim);
      if (!(await terminateAndWait(victim))) {
        process.stderr.write(
          "[s1:" + victim.credHash + "] evicted child did not exit after SIGKILL; refusing replacement for " + credHash + "\n",
        );
        keepKillingUntilExit(victim);
        throw new Error(
          "Tenant capacity limit reached (" + max + " concurrent SentinelOne tenants): evicted child has not exited; try again shortly",
        );
      }
      retiring.delete(victim);
    }

    expireOverdueCallers(start);
    if (liveCallers(start).length === 0) {
      forgetChild(credHash, starting);
      rejectStart(start, new SpawnCancelledError());
      return releasePermit;
    }
    if (!liveCallers(start).some((c) => c.deadline > Date.now())) {
      forgetChild(credHash, starting);
      rejectStart(start, new SpawnQueueTimeoutError(spawnQueueTimeoutMs()));
      return releasePermit;
    }

    // Launch. From here the queue budget no longer applies; readiness has its
    // own timeout.
    start.launched = true;
    let waitUntilReady!: () => Promise<void>;
    try {
      waitUntilReady = await launchChild(starting, start.token, start.baseUrl);
      await waitUntilReady();
    } catch (err) {
      if (
        err instanceof Error &&
        err.message.startsWith("purple-mcp child did not become ready within") &&
        starting.proc &&
        starting.proc.exitCode === null &&
        starting.proc.signalCode === null &&
        children.get(credHash) === starting
      ) {
        const kept = starting;
        const followUp = deferredReady();
        kept.ready = followUp.promise;
        pending.reject(err);
        rejectStart(start, err);
        process.stderr.write("[s1:" + credHash + "] keeping still-starting child after ready timeout\n");
        releasePermit = false;
        void waitUntilReady()
          .then(followUp.resolve, (followUpError) => {
            followUp.reject(followUpError);
            if (!signalChild(kept, "SIGKILL")) {
              process.stderr.write("[s1:" + credHash + "] failed to kill child after spawn error\n");
            }
            forgetChild(credHash, kept);
          })
          .finally(() => {
            activeStarts--;
            pumpColdStarts();
          });
        return false;
      }
      pending.reject(err);
      throw err;
    }
    pending.resolve();
    resolveStart(start, starting);
  } catch (err) {
    if (starting) {
      if (!signalChild(starting, "SIGKILL")) {
        process.stderr.write("[s1:" + credHash + "] failed to kill child after spawn error\n");
      }
      forgetChild(credHash, starting);
    }
    rejectStart(start, err);
  } finally {
    if (releasePermit) {
      // Caller releases via finally in pump.
    }
  }
  return releasePermit;
}

/**
 * Wait until a joiner's shared start launches, bounded by the joiner's own
 * budget. Once launched, wait for readiness without the queue budget.
 */
async function joinStart(
  start: ColdStart,
  callerGone?: () => boolean,
  signal?: AbortSignal,
): Promise<TenantChild> {
  return addCaller(start, callerGone, signal);
}

/**
 * Look up or spawn a tenant child and increment `child.inFlight` for the
 * caller. Callers MUST decrement `child.inFlight` once their request finishes.
 */
async function getOrSpawnChild(
  token: string,
  baseUrl: string,
  callerGone?: () => boolean,
  callerSignal?: AbortSignal,
): Promise<TenantChild> {
  const credHash = hashCreds(token, baseUrl);
  // A start for this tenant that has not launched yet (queued, or holding a
  // permit while it evicts) is joined under the caller's own wait budget.
  const queued = queuedStarts.get(credHash);
  if (queued && !queued.settled && !queued.launched) {
    return joinStart(queued, callerGone, callerSignal);
  }

  const existing = children.get(credHash);
  if (existing) {
    existing.lastUsed = Date.now();
    existing.inFlight++;
    try {
      await existing.ready;
      return existing;
    } catch (err) {
      existing.inFlight = Math.max(0, existing.inFlight - 1);
      throw err;
    }
  }

  if (callerGone?.() || callerSignal?.aborted) throw new SpawnCancelledError();
  const start: ColdStart = {
    credHash,
    token,
    baseUrl,
    callers: new Set(),
    child: null,
    launched: false,
    settled: false,
    queued: true,
  };
  queuedStarts.set(credHash, start);
  coldStartQueue.push(start);
  const result = addCaller(start, callerGone, callerSignal);
  pumpColdStarts();
  return result;
}

/** Number of cold starts waiting in the queue (tests/diagnostics). */
export function queuedColdStartCount(): number {
  return coldStartQueue.length;
}

async function launchChild(
  child: TenantChild,
  token: string,
  baseUrl: string,
): Promise<() => Promise<void>> {
  if (shuttingDown) throw new Error("sentinelone-mcp is shutting down");
  const { credHash } = child;
  const port = await allocatePort();
  if (shuttingDown) throw new Error("sentinelone-mcp is shutting down");
  child.port = port;
  // Random auth token — purple-mcp's docker-entrypoint refuses the placeholder
  // value, and on streamable-http with --allow-remote-access we want a token
  // set anyway. We don't expose this child to the network, only loopback,
  // so the value just has to not be the placeholder.
  const internalAuthToken = randomUUID();

  const env: NodeJS.ProcessEnv = {
    ...process.env,
    PURPLEMCP_CONSOLE_TOKEN: token,
    PURPLEMCP_CONSOLE_BASE_URL: baseUrl,
    PURPLEMCP_AUTH_TOKEN: internalAuthToken,
    MCP_MODE: "streamable-http",
    MCP_HOST: "127.0.0.1",
    MCP_PORT: String(port),
    PURPLEMCP_STATELESS_HTTP: "True",
  };

  const { python, cwd } = resolvePurpleMcpLaunch();

  // Spawn purple-mcp via the venv python directly. We avoid the docker-entrypoint
  // shell wrapper so we don't need /bin/sh quirks; the CLI handles its own args.
  const proc = spawn(
    python,
    [
      "-u",
      "-m",
      "purple_mcp.cli",
      "--mode",
      "streamable-http",
      "--host",
      "127.0.0.1",
      "--port",
      String(port),
    ],
    {
      cwd,
      env,
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  child.proc = proc;
  if (shuttingDown) {
    signalChild(child, "SIGTERM");
    throw new Error("sentinelone-mcp is shutting down");
  }

  // Tag child stdout/stderr with the tenant hash for debuggability.
  proc.stdout?.on("data", (chunk) => {
    process.stderr.write(`[s1:${credHash}:out] ${chunk}`);
  });
  proc.stderr?.on("data", (chunk) => {
    process.stderr.write(`[s1:${credHash}:err] ${chunk}`);
  });
  // A spawn failure — most commonly ENOENT when PURPLE_MCP_PYTHON points at a
  // missing interpreter — emits an 'error' event on the child. With NO listener
  // Node re-throws it as an uncaught exception, crashing the ENTIRE wrapper and
  // taking every other tenant down with it (followed by a container restart).
  // Capture it here so the failure stays scoped to THIS request: record it,
  // clean up, and let waitForReady() surface it so getOrSpawnChild rejects and
  // the /mcp handler returns a clean 502 for this tenant. The next request
  // retries a fresh spawn.
  let spawnError: Error | null = null;
  let bootFinished = false;
  // `on`, not `once`: a failed spawn emits 'error', and the cleanup `kill`
  // below can emit a second one. With no listener Node re-throws it and
  // takes down every tenant.
  proc.on("error", (err) => {
    spawnError = err;
    process.stderr.write(`[s1:${credHash}] purple-mcp failed to spawn: ${err}\n`);
    forgetChild(credHash, child);
  });

  proc.on("exit", (code, signal) => {
    process.stderr.write(`[s1:${credHash}] purple-mcp exited code=${code} signal=${signal}\n`);
    // Only a death during boot is a spawn failure. A later exit (idle
    // eviction, crash) just drops this entry if it is still the current one.
    if (!bootFinished && !spawnError) {
      spawnError = new Error(`purple-mcp exited before ready code=${code} signal=${signal}`);
    }
    forgetChild(credHash, child);
  });

  const timeoutMs = spawnReadyTimeoutMs();
  return async () => {
    await waitForReady(port, timeoutMs, () => spawnError);
    bootFinished = true;
    child.booted = true;
  };
}

/** Drop idle children. Started from the process entrypoint, not on import. */
export function evictIdleChildren(now = Date.now()): void {
  const idleMs = idleEvictMs();
  for (const [hash, child] of children) {
    // Skip children that are still starting or actively serving a request.
    if (!child.booted || child.inFlight > 0) continue;
    if (now - child.lastUsed <= idleMs) continue;
    process.stderr.write(`[s1:${hash}] evicting idle child after ${idleMs}ms\n`);
    // Signal first. Only drop the entry if the signal was delivered (or the
    // process is already gone). A late `exit` then cannot delete a replacement
    // that reserved this hash before the old process actually died.
    if (!signalChild(child, "SIGTERM")) continue;
    // Charge the slot until the process actually exits, and escalate to
    // SIGKILL (then periodic SIGKILL) if it does not.
    forgetChild(hash, child);
    retireChild(child);
  }
}

/** Idle eviction sweep. Started from the process entrypoint, not on import. */
export function startIdleEviction(): NodeJS.Timeout {
  const timer = setInterval(() => evictIdleChildren(), 60_000);
  timer.unref();
  return timer;
}

export interface BuildAppOptions {
  /**
   * Override the resolved S2S secret (tests). Production startup passes the
   * value from `resolveS2sSecret()`. An empty string skips the header check
   * and is only reachable for tests or after MCP_ALLOW_INSECURE_DEV=1.
   * Known placeholders are refused here too.
   */
  s2sSecret?: string;
  /** Pass `false` to silence Fastify logs (tests). */
  logger?: false;
}

function singleHeader(value: string | string[] | undefined): string | undefined {
  if (Array.isArray(value)) return singleHeader(value[0]);
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

// ---------- HTTP server ----------

export function buildApp(opts: BuildAppOptions = {}): FastifyInstance {
  // One read of CONDUIT_S2S_SECRET, fail-closed. An explicit option is how
  // tests (and the insecure-dev listen path) supply the already-resolved value.
  // Empty is not a production "enforcement disabled" switch.
  let s2sSecret: string;
  if (opts.s2sSecret !== undefined) {
    s2sSecret = opts.s2sSecret.trim();
    rejectPlaceholderSecret(s2sSecret);
  } else {
    s2sSecret = resolveS2sSecret().secret;
  }

  const app = Fastify({
    logger: opts.logger === false ? false : { level: process.env.LOG_LEVEL ?? "info" },
  });

  app.get("/health", async () => ({
    status: "ok",
    tenants: occupiedSlots(),
    maxTenants: maxChildren(),
  }));

  // We accept the request body as a Buffer so we can forward it verbatim
  // without having to know whether it's a single JSON-RPC request, a batch,
  // or anything else. This also avoids re-serializing.
  app.addContentTypeParser(
    ["application/json", "application/json-rpc", "application/*+json"],
    { parseAs: "buffer" },
    (_req, body, done) => done(null, body),
  );

  app.post("/mcp", async (req, reply) => {
    // Empty s2sSecret is only reachable for tests or MCP_ALLOW_INSECURE_DEV=1.
    // A configured secret is always enforced, before any credential extraction.
    const presented = singleHeader(req.headers[S2S_HEADER]);
    if (s2sSecret && !verifyS2sHeader(presented, s2sSecret)) {
      reply.code(401);
      return {
        error: "Missing or invalid X-Gateway-S2S header: this endpoint only accepts requests signed by the gateway.",
      };
    }

    // Gateway mode: tenant credentials come only from request headers.
    // PURPLEMCP_CONSOLE_TOKEN / PURPLEMCP_CONSOLE_BASE_URL in the process
    // environment are not a fallback — a missing header pair is 401.
    const creds = readTenantCredentials(req.headers);

    if (!creds) {
      // 401, not 400. Vendor-monitor POSTs `initialize` with no tenant
      // credentials and only treats 401/403 as reachable-but-auth-gated.
      // A 400 marks the slug DOWN while the container is healthy. purple-mcp
      // is a per-tenant child and cannot serve initialize or tools/list
      // without console credentials, so every /mcp method is auth-gated
      // (same posture as nutanix-mcp and blackpoint-mcp).
      reply.code(401);
      return {
        jsonrpc: "2.0",
        id: null,
        error: {
          code: -32001,
          message:
            "Unauthorized: missing SentinelOne credentials. Set X-S1-API-Token and X-S1-Console-URL.",
        },
      };
    }

    // Watch the client connection from before the child lookup, so a caller
    // that disconnects while its child is starting or while the child has not
    // yet sent response headers still releases this request's inFlight count
    // and cancels the upstream fetch.
    const upstreamAbort = new AbortController();
    let clientGone = false;
    let timedOut = false;
    const onClientClose = () => {
      if (reply.raw.writableEnded) return;
      clientGone = true;
      upstreamAbort.abort();
    };
    reply.raw.once("close", onClientClose);
    if (reply.raw.destroyed) onClientClose();

    let child: TenantChild;
    try {
      child = await getOrSpawnChild(
        creds.token,
        creds.baseUrl,
        () => clientGone || reply.raw.destroyed,
        upstreamAbort.signal,
      );
    } catch (err) {
      reply.raw.off("close", onClientClose);
      req.log.error({ err }, "failed to spawn purple-mcp child");
      if (err instanceof SpawnQueueTimeoutError) {
        reply.code(503).header("retry-after", "5");
        return {
          jsonrpc: "2.0",
          id: null,
          error: {
            code: -32005,
            message: err.message,
            data: { retryable: true, retryAfterSeconds: 5 },
          },
        };
      }
      reply.code(502);
      return {
        jsonrpc: "2.0",
        id: null,
        error: {
          code: -32002,
          message: `Failed to start SentinelOne MCP server: ${err instanceof Error ? err.message : String(err)}`,
        },
      };
    }

    let released = false;
    const releaseChild = () => {
      if (released) return;
      released = true;
      child.inFlight = Math.max(0, child.inFlight - 1);
      child.lastUsed = Date.now();
    };

    if (clientGone || reply.raw.destroyed) {
      // Caller left while the child was being looked up or started.
      releaseChild();
      reply.raw.off("close", onClientClose);
      return reply;
    }

    child.lastUsed = Date.now();

    // Forward the request to the child's /mcp endpoint.
    const upstream = `http://127.0.0.1:${child.port}/mcp`;
    const fwdHeaders: Record<string, string> = {
      "content-type": (req.headers["content-type"] as string) ?? "application/json",
      accept: (req.headers["accept"] as string) ?? "application/json, text/event-stream",
    };
    // Forward MCP session id if present (for stateful clients)
    const sessionId = req.headers["mcp-session-id"];
    if (typeof sessionId === "string") fwdHeaders["mcp-session-id"] = sessionId;

    const body = req.body as Buffer | undefined;

    // One deadline covers the wait for response headers and the whole body
    // stream. Aborting the signal also cancels the body stream.
    const timeoutMs = upstreamTimeoutMs();
    const deadline = setTimeout(() => {
      timedOut = true;
      upstreamAbort.abort();
    }, timeoutMs);
    deadline.unref();

    const failUpstream = (err: unknown) => {
      releaseChild();
      clearTimeout(deadline);
      if (clientGone || reply.raw.destroyed) {
        // Nobody is left to read a response.
        return reply;
      }
      if (timedOut) {
        req.log.error({ timeoutMs }, "upstream request timed out");
        reply.code(504);
        return {
          jsonrpc: "2.0",
          id: null,
          error: {
            code: -32004,
            message: `SentinelOne MCP server did not finish responding within ${timeoutMs}ms`,
          },
        };
      }
      req.log.error({ err }, "upstream fetch failed");
      reply.code(502);
      return {
        jsonrpc: "2.0",
        id: null,
        error: {
          code: -32003,
          message: `purple-mcp upstream unreachable: ${err instanceof Error ? err.message : String(err)}`,
        },
      };
    };

    let upstreamRes: Response;
    try {
      upstreamRes = await fetch(upstream, {
        method: "POST",
        headers: fwdHeaders,
        body: body ? new Uint8Array(body) : undefined,
        signal: upstreamAbort.signal,
      });
    } catch (err) {
      return failUpstream(err);
    }

    // Mirror upstream status + relevant headers, then stream the body.
    reply.code(upstreamRes.status);
    upstreamRes.headers.forEach((value, key) => {
      // Skip hop-by-hop headers; let Fastify/Node manage transfer encoding.
      const lower = key.toLowerCase();
      if (
        lower === "transfer-encoding" ||
        lower === "connection" ||
        lower === "keep-alive" ||
        lower === "content-length"
      ) {
        return;
      }
      reply.header(key, value);
    });

    if (!upstreamRes.body) {
      releaseChild();
      clearTimeout(deadline);
      return reply.send();
    }
    // Stream the body through. Fastify accepts a Node Readable, so convert.
    try {
      const { Readable } = await import("node:stream");
      const nodeStream = Readable.fromWeb(upstreamRes.body as any);
      const finish = () => {
        releaseChild();
        clearTimeout(deadline);
      };
      nodeStream.once("end", finish);
      nodeStream.once("close", finish);
      nodeStream.once("error", (err: Error) => {
        finish();
        if (timedOut) {
          req.log.error({ timeoutMs }, "upstream response stream timed out");
        } else if (!clientGone) {
          req.log.error({ err }, "upstream response stream failed");
        }
        // Headers are already sent; end the client response.
        if (!reply.raw.destroyed) reply.raw.destroy();
      });
      reply.raw.once("close", finish);
      if (reply.raw.destroyed || clientGone) {
        // Caller left before the stream was wired up.
        upstreamAbort.abort();
        finish();
      }
      return reply.send(nodeStream);
    } catch (err) {
      releaseChild();
      clearTimeout(deadline);
      upstreamAbort.abort();
      throw err;
    }
  });

  return app;
}

/**
 * HTTP entrypoint. Refuses to listen without a real CONDUIT_S2S_SECRET unless
 * MCP_ALLOW_INSECURE_DEV=1, which forces 127.0.0.1. A configured secret honors
 * MCP_HTTP_HOST. GET /health stays unauthenticated.
 */
export async function startHttpServer(opts: { logger?: false } = {}): Promise<FastifyInstance> {
  const decision = resolveS2sSecret();
  const host = resolveBindHost(decision.insecureDev);
  if (decision.insecureDev) {
    // Logged only after resolveBindHost accepts a loopback host, so a refused
    // non-loopback MCP_HTTP_HOST does not claim the server is starting.
    // console.error so LOG_LEVEL cannot hide it. The secret is not included.
    console.error(INSECURE_DEV_WARNING);
  }
  const app = buildApp({ logger: opts.logger, s2sSecret: decision.secret });
  const port = Number(process.env.PORT ?? 8080);
  await app.listen({ host, port });
  const bound = app.server.address();
  const where =
    bound && typeof bound === "object" ? `${bound.address}:${bound.port}` : `${host}:${port}`;
  process.stderr.write(`[s1] sentinelone-mcp wrapper listening on ${where}\n`);
  return app;
}

export function shutdownChildren(signal: string): void {
  shuttingDown = true;
  process.stderr.write(`[s1] received ${signal}, shutting down\n`);
  for (const child of [...children.values(), ...retiring]) {
    if (!child.proc) continue;
    if (!signalChild(child, "SIGTERM")) {
      process.stderr.write(`[s1:${child.credHash}] shutdown signal failed\n`);
    }
  }
}
