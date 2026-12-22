# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Fixed

- Serialize admission through reservation, eviction, port allocation and spawn. A start evicts only for its own reservation. Waiting starts wake when a busy child becomes idle.
- Allocate the loopback port after the eviction victim exits. On Linux, verify the listener belongs to the child or a descendant before readiness and each forwarded request. Verification failures return `502`. Discard the child on readiness failure or ownership mismatch, but keep a warm child on procfs read errors. Log the procfs error code and path server-side and return a generic message to the client. Omit the PID and port from ownership errors sent to clients. Without Linux procfs, log once to stderr and retain HTTP-only readiness.
- Enforce each caller's monotonic queue budget through port allocation until process launch. Expired callers get retryable `503` even when admission fails.
- Release finished caller records immediately. When the last caller leaves before eviction, cancel the start and release its permit.
- Wake waiting starts when a cached or retiring child exits. Failed children count toward capacity while the wrapper retries SIGKILL until it observes exit. Any retiring child blocks further admission evictions, so unrelated tenants may receive `502` until exit or capacity opens.
- Protect children from eviction during readiness handoff and exclude disconnected callers from the in-flight count.

- Memory and CPU saturation on small containers (0.25 vCPU / 0.5Gi), including `purple-mcp` child startups that missed the 90 s ready timeout (WYREAI-2285).

### Changed

- `MAX_CHILDREN` now defaults from the container cgroup memory limit (`2` on `0.5Gi`, `4` on `1Gi`, up to `50`; `50` when unlimited or undetected) instead of a fixed `50`. An explicit `MAX_CHILDREN` still overrides it.
- At capacity, the wrapper can evict the least-recently-used idle child. If all children are busy or starting, or an earlier eviction is still pending, admission waits up to 3 seconds for capacity. If no slot or eligible victim is available then, the request gets `502` (`-32002`). The replacement launches only after the victim exits, with a separate 3-second exit limit. Idle eviction skips children with in-flight requests.
- Drop the `opentelemetry-api==1.45.1` pin from `upstream-constraints.txt`, so the container image installs upstream purple-mcp's locked `opentelemetry-api` 1.36.0 instead of 1.45.1. The 1.45.1 pin conflicted with the locked `opentelemetry-sdk` 1.36.0 and `opentelemetry-semantic-conventions` 0.57b0 (both require `opentelemetry-api==1.36.0`) and broke `logfire` 4.3.0 imports. The `opentelemetry-api` 1.36.0 CVEs stay open until upstream bumps logfire and OpenTelemetry together (WYREAI-2359).
- Add a `RUN uv pip check` step to the `Dockerfile` upstream stage after the constraints overlay, so the image build fails when the overlaid purple-mcp venv has unmet or conflicting dependency requirements.

### Added

- `MAX_PENDING_COLD_STARTS` (default `MAX_CHILDREN + 8`) bounds distinct queued tenants. Together with `MAX_QUEUED_CALLERS_PER_TENANT` (default `8`, maximum `64` live callers per queued or admitting tenant), it bounds retained pre-launch waiters. Exceeding either limit returns retryable `503` with `Retry-After: 5` and JSON-RPC `-32005`.
- `MAX_CONCURRENT_SPAWNS` (default `1`) limits parallel startup after spawn. A retained child keeps its startup slot through the follow-up readiness wait.
- `UPSTREAM_TIMEOUT_MS` (default `120000`) bounds each proxied request to a child. A timeout before response headers returns `504` (JSON-RPC `-32004`). The upstream fetch is aborted and the child released when the caller disconnects.
- Idle-sweep eviction now escalates from SIGTERM to SIGKILL like capacity eviction, and keeps retrying SIGKILL on an evicted child that has not exited, so its slot is not held forever.
- A caller that disconnects or runs out of budget before the wrapper signals a victim never causes a warm child to be evicted. Once signalled, eviction continues. If no live caller remains after port allocation, skip the replacement and release the reserved slot.
- A queued cold start shared by several callers for the same tenant is also dropped as soon as its last remaining caller disconnects, freeing its slot and its place in the queue.
- `SPAWN_QUEUE_TIMEOUT_MS` (default `20000`) bounds each caller's wait through queueing, victim exit and port allocation until launch. When the budget runs out, the caller gets `503` with `Retry-After: 5` (JSON-RPC `-32005`, retryable).
- Queued starts hold no tenant slot. A start reserves its slot during admission before signalling a warm child.
- After the bounded wait for evicted children to exit, a new tenant is rejected instead of evicting another warm idle child while earlier evictions are still exiting.
- `SPAWN_QUEUE_TIMEOUT_MS` values above `60000` are clamped to `60000`, below the 90 s SentinelOne gateway deadline and within Node's timer range.
- A finished or failed cold start only removes its own cold-start queue entry, so later callers for the same tenant still join a newer retry and wait until its child is ready. Callers whose queue budget has run out are rejected with the retryable `503` at admission and before any handoff or eviction, even if their timer has not fired yet. A start never replaces a child that another start for the same tenant already cached.

### Security

- Bump vite to 8.4.3 (via lockfile refresh) to fix CVE-2026-140097 / GHSA-p4f5-76q4-ffq7 in the dev server (WYREAI-2194).

### Added
- Initial release: multitenant Streamable HTTP wrapper around `sentinel-one/purple-mcp`.
- Fastify proxy on `:8080` exposing `POST /mcp` and `GET /health`.
- Per-tenant lazy spawning of `purple-mcp --mode streamable-http` children, keyed by `(token, base-url)` hash, with idle eviction.
- Header-based credential injection (`x-purplemcp-token`, `x-purplemcp-base-url`).
- Multi-stage Dockerfile bundling `uv`-installed `purple-mcp` plus the Node proxy.
- GitHub Actions workflow that builds and publishes the image to `ghcr.io/wyre-technology/sentinelone-mcp`.

### Changed
- Default `IDLE_EVICT_MS` raised from 15 min to 60 min so a spawned purple-mcp child stays warm longer between requests, reducing how often a request pays purple-mcp's ~10s cold start (which can exceed the gateway's per-vendor tool-fetch timeout and briefly hide SentinelOne tools).

### Added
- `MAX_CHILDREN` env-overridable cap (default 50) on the number of distinct concurrent purple-mcp tenant children. Without a cap, a burst of distinct tenants could spawn unbounded child processes, each with a real memory/CPU footprint, risking resource exhaustion for the whole gateway. When at capacity, a new-tenant spawn is rejected with a clear `502`/`-32002` error (same shape as existing spawn-failure errors) rather than evicting an existing child — there's no in-flight/"busy" tracking on `TenantChild` yet, so an LRU-style evict-to-make-room could kill a child mid-flight on a concurrent request from that same tenant. `GET /health` now also reports `maxTenants` alongside `tenants`.

### Fixed
- Console URLs now have surrounding whitespace and trailing slashes stripped before being passed to purple-mcp, preventing configuration failures for URLs ending in a slash.
- Concurrent callers for the same tenant share one in-flight purple-mcp spawn and wait until it is listening. In-flight spawns count toward `MAX_CHILDREN` (a non-numeric or non-positive value falls back to 50). Idle eviction skips a child that is still starting, and a child `exit` or `error` removes the cache entry only when it still points at that child.
- **Credless vendor-monitor `initialize` returned HTTP 400, so public status marked `sentinelone` DOWN while the container was healthy.** Missing tenant credentials now return **401** (JSON-RPC `-32001`), which the monitor treats as reachable but auth-gated. `POST /mcp` also accepts the catalog headers `X-S1-API-Token` and `X-S1-Console-URL` (case-insensitive), and still accepts legacy `x-purplemcp-token` / `x-purplemcp-base-url`. S2S verification and `GET /health` are unchanged.
- **purple-mcp child failed to spawn (`spawn … ENOENT`), so the gateway returned `HTTP 502 for sentinelone` on tool discovery and clients saw no SentinelOne tools.** The `uv`-built virtualenv pointed `.venv/bin/python` at a uv-managed CPython living outside `/opt/purple-mcp`, leaving a dangling symlink once only `/opt/purple-mcp` was copied into the runtime stage. Pin `uv` to the system interpreter (`UV_PYTHON_PREFERENCE=only-system`, `UV_PYTHON_DOWNLOADS=never`, `uv sync --python /usr/local/bin/python3.12`) so the venv interpreter exists in the runtime image, and add a build-time smoke test (`purple_mcp.cli --help`) that fails the build if it ever regresses.
- Spawn failures no longer crash the whole wrapper. The child `ChildProcess` `'error'` event is now handled: the failure is scoped to the offending request (clean `502` / `-32002`), other tenants keep serving, and the next request retries a fresh spawn. Previously an unhandled `'error'` event threw, killing the process for all tenants and triggering a container restart loop.
