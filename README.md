# sentinelone-mcp

Multitenant Streamable HTTP wrapper for [sentinel-one/purple-mcp](https://github.com/Sentinel-One/purple-mcp), built so the [WYRE-AI MCP gateway](https://mcp.wyre.ai) can forward per-tenant SentinelOne credentials as HTTP headers.

## Why

`purple-mcp` is a great first-party MCP server, but it reads its SentinelOne console token + URL from environment variables at process startup, which makes it single-tenant per container. Our gateway is multi-tenant: every request carries the calling org's credentials as HTTP headers, and the vendor container has to translate those headers into something the upstream understands.

This image bundles `purple-mcp` plus a small Node/Fastify proxy. The proxy:

1. Listens on `:8080` with `POST /mcp` and `GET /health`.
2. Requires a valid `X-Gateway-S2S` proof, then reads `X-S1-API-Token` and `X-S1-Console-URL` from that request (legacy `x-purplemcp-token` / `x-purplemcp-base-url` still accepted). A request missing either the token or the console URL, after per-field fallback, gets **401**, which Conduit's vendor-monitor treats as reachable but auth-gated. There is no fallback to `PURPLEMCP_CONSOLE_*` in the environment.
3. Lazily spawns one `purple-mcp --mode streamable-http` child per `(token, base-url)` tenant on a private loopback port, with the right env vars set.
4. Proxies the request body to that child and streams the response back.
5. Evicts idle children after 60 minutes (`IDLE_EVICT_MS`).

The result is a single container that the gateway can talk to like any other vendor MCP server.

## Configuration

| Env var | Default | Notes |
|---|---|---|
| `PORT` | `8080` | Public listen port. |
| `MCP_HTTP_HOST` | `0.0.0.0` when a real secret is set | Bind address. A configured `CONDUIT_S2S_SECRET` honors this value, including `0.0.0.0`. Unset keeps that historical bind. The image and Compose set `0.0.0.0` inside the container and publish `127.0.0.1:8080:8080` on the host. |
| `CONDUIT_S2S_SECRET` | — | Required. Service-to-service secret. The process logs an error and exits non-zero when this is empty or a known placeholder (`changeme`, `secret`, `replace-me`, `replace-with-a-real-secret`, and the other example values). Generate one with `openssl rand -hex 32`. Compose will not start without it. The value is never logged. |
| `MCP_ALLOW_INSECURE_DEV` | unset | Set to exactly `1` only for local development to start without `CONDUIT_S2S_SECRET`. The process logs a warning, does not enforce `X-Gateway-S2S`, and binds `127.0.0.1` only. A non-loopback `MCP_HTTP_HOST` refuses to start. A known placeholder secret still refuses to start. |
| `PURPLE_MCP_DIR` | `/opt/purple-mcp` | Where purple-mcp source + venv live. |
| `PURPLE_MCP_PYTHON` | `/opt/purple-mcp/.venv/bin/python` | Python interpreter from the upstream venv. |
| `IDLE_EVICT_MS` | `3600000` | Idle tenant timeout (60 min). Longer keeps children warm and avoids repeated cold starts. |
| `SPAWN_READY_TIMEOUT_MS` | `90000` | How long to wait for a child to start serving HTTP (90s). A still-starting child is kept after the first timeout so the next request can reuse it instead of killing and respawning it; a second timeout cleans it up. |
| `MAX_CHILDREN` | cgroup-aware (`2` on `0.5Gi`, `4` on `1Gi`, up to `50`) | Cap on distinct concurrent tenant children. Defaults from the container's cgroup memory limit (~140 MiB wrapper reserve + ~180 MiB per child) so small containers do not OOM-thrash; falls back to `50` when unlimited. When at capacity, the least-recently-used idle child is evicted and the replacement is spawned only after that child has actually exited. Evicted children whose exit is not yet observed still count toward the cap; a new tenant waits up to 3 s for them to exit, and is rejected (`502`) if they have not exited or if all children are starting or serving requests. `GET /health` `tenants` counts evicted-but-not-yet-exited children too. |
| `MAX_CONCURRENT_SPAWNS` | `1` | Maximum number of spawned children booting at once. Admission stays serial. Values above 1 let the next tenant enter admission as soon as the previous process has spawned. A child kept after its first readiness timeout holds its startup slot through the follow-up wait. |
| `UPSTREAM_TIMEOUT_MS` | `120000` | Maximum time for one proxied `/mcp` request to a `purple-mcp` child, from sending it until its response has fully streamed back (120 s). On timeout before response headers the caller gets `504` (JSON-RPC `-32004`); a stream that exceeds it is cut off. The upstream fetch is also aborted, and the child marked idle again, when the caller disconnects, including before response headers arrive. Invalid values fall back to the default. |
| `MAX_PENDING_COLD_STARTS` | `MAX_CHILDREN + 8` | Maximum distinct tenants waiting to enter admission. A full queue rejects new tenants with retryable `503`. Invalid or nonpositive values use the default. |
| `MAX_QUEUED_CALLERS_PER_TENANT` | `8` | Maximum live callers sharing one queued or admitting start, including its first caller. Excess callers immediately get `503` with `Retry-After: 5` and JSON-RPC `-32005`. Only positive integers are valid. Other values use the default. Values above `64` are capped at `64`. |
| `SPAWN_QUEUE_TIMEOUT_MS` | `20000` | Monotonic budget per caller until process launch, including queue time, eviction waits and port allocation. Expired callers get `503` with `Retry-After: 5` and JSON-RPC `-32005` (`data.retryable: true`). Invalid values use the default. Values above `60000` are capped at `60000`. |
| `LOG_LEVEL` | `info` | Fastify log level. Startup refusals and the insecure-dev warning go to stderr and are not filtered by this level. |

Copy [`.env.example`](.env.example). Leave `CONDUIT_S2S_SECRET` empty in that file; put a real value only in an uncommitted `.env` or the process environment.

### Cold starts and listener ownership

The wrapper admits one tenant at a time. It reserves a slot, waits for any eviction victim to exit, then allocates a loopback port and spawns the child. The wrapper checks for live callers before signalling a victim and again just before launch. Once signalled, eviction continues even if every caller disconnects or times out. If no live caller remains after port allocation, the wrapper skips the replacement and releases the reserved slot.

The two queue limits bound the number of callers waiting for launch to `(MAX_PENDING_COLD_STARTS + 1) × MAX_QUEUED_CALLERS_PER_TENANT`, including the tenant in admission. Finished callers release their places immediately.

On Linux, before marking a child ready and before forwarding each request, the wrapper checks that the loopback listener belongs to the child PID or a descendant. It matches the socket inode in `/proc/net/tcp` or `/proc/net/tcp6` against process file descriptors. Any verification failure blocks forwarding and returns `502`. The wrapper discards the child if verification fails during readiness or ownership no longer matches. If a procfs read fails, the wrapper logs the error code and path server-side and returns a generic listener check message to the client. It keeps a warm child for a later request. Without Linux procfs, the wrapper logs one warning to stderr and relies on HTTP readiness alone.

**Accepted tradeoffs**

A failed child stays in the retiring set and counts toward capacity until the wrapper observes its exit. This prevents undercounting live processes. The wrapper retries `SIGKILL` until exit. While any child is retiring, admission will not evict another warm idle child. Unrelated tenants may receive `502` until the wrapper observes the exit or capacity opens.

## Request headers

This server is gateway mode. It does not read `PURPLEMCP_CONSOLE_TOKEN` or `PURPLEMCP_CONSOLE_BASE_URL` from the environment for an incoming request. The gateway must forward these headers on every `/mcp` request. Names are case-insensitive. When both pairs are present, the `X-S1-*` value wins per field.

| Header | SentinelOne credential |
|---|---|
| `X-Gateway-S2S` | Service-to-service proof. Required on `/mcp` when `CONDUIT_S2S_SECRET` is set. Not a SentinelOne credential. |
| `X-S1-API-Token` | `PURPLEMCP_CONSOLE_TOKEN` passed to that request's child (Account- or Site-level service user token). Catalog `headerMapping` name. |
| `X-S1-Console-URL` | `PURPLEMCP_CONSOLE_BASE_URL` passed to that request's child (e.g. `https://yourtenant.sentinelone.net`). Catalog `headerMapping` name. |
| `x-purplemcp-token` | Legacy alias for the API token. |
| `x-purplemcp-base-url` | Legacy alias for the console URL. |

Console URLs from `X-S1-Console-URL` or `x-purplemcp-base-url` have surrounding whitespace and trailing slashes stripped before being passed to purple-mcp.

### X-Gateway-S2S

With `CONDUIT_S2S_SECRET` set, every `POST /mcp` must include `X-Gateway-S2S`. The check is `verifyS2sHeader` in [`src/s2s-verify.ts`](src/s2s-verify.ts): the header value is `t=<unix seconds>,v1=<hex>`, where the hex is HMAC-SHA256 of the literal string `t=<unix seconds>` keyed with `CONDUIT_S2S_SECRET` (64 lowercase hex characters). The timestamp must be within 300 seconds of the server clock. A missing or invalid header is HTTP 401, before tenant credentials are read, and the secret is not logged.

```
X-Gateway-S2S: t=1710000000,v1=<hmac-sha256 hex of "t=1710000000">
```

In gateway mode, `/mcp` also requires `X-S1-API-Token` and `X-S1-Console-URL` (or the legacy `x-purplemcp-*` pair, including a mixed pair). A request missing either credential is HTTP 401 (JSON-RPC `-32001`) and does not fall back to `PURPLEMCP_CONSOLE_*` in the process environment. Vendor-monitor's credless `initialize` probe relies on that: 401/403 means the sidecar is up but auth-gated, while 400 marks the slug DOWN.

`GET /health` stays unauthenticated and does not read credentials.

## Build

```bash
docker build -t ghcr.io/wyre-ai/sentinelone-mcp:latest .
```

The image listens on `0.0.0.0` inside the container (`MCP_HTTP_HOST`) and refuses to start until `CONDUIT_S2S_SECRET` is set. Publish the port on loopback. SentinelOne credentials arrive on each request as headers; they are not read from the environment.

```bash
docker run --rm \
  -e CONDUIT_S2S_SECRET="$(openssl rand -hex 32)" \
  -p 127.0.0.1:8080:8080 \
  ghcr.io/wyre-ai/sentinelone-mcp:latest
```

Compose refuses to start when `CONDUIT_S2S_SECRET` is unset, publishes `127.0.0.1:8080:8080`, and does not inject `PURPLEMCP_CONSOLE_TOKEN` or `PURPLEMCP_CONSOLE_BASE_URL`:

```bash
CONDUIT_S2S_SECRET="$(openssl rand -hex 32)" docker compose up --build
```

Local HTTP without a secret is development-only. It binds `127.0.0.1` and logs a warning. A non-loopback `MCP_HTTP_HOST` (including `0.0.0.0`) makes startup exit:

```bash
npm run build
MCP_ALLOW_INSECURE_DEV=1 npm start
```

## Verifying the image

Release images on `ghcr.io/wyre-ai/sentinelone-mcp` are signed with
[cosign](https://docs.sigstore.dev/cosign/overview/) keyless signing (Sigstore,
GitHub OIDC) by the shared
[release workflow](https://github.com/WYRE-AI/reusable-workflows#verifying-the-image).
Releases published before signing was turned on are not signed.

**cosign v3 or later is required.** Images are signed with cosign v3, which uses
the new Sigstore bundle format; cosign v2 does not find the signature.

Resolve the tag to a digest, then verify the digest:

```bash
IMAGE=ghcr.io/wyre-ai/sentinelone-mcp
DIGEST=$(docker buildx imagetools inspect "$IMAGE:latest" --format '{{json .Manifest.Digest}}' | tr -d '"')

cosign verify "$IMAGE@$DIGEST" \
  --certificate-identity-regexp '^https://github\.com/WYRE-AI/reusable-workflows/\.github/workflows/mcp-server-release\.yml@.+$' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-repository WYRE-AI/sentinelone-mcp \
  --certificate-github-workflow-ref refs/heads/main \
  --certificate-github-workflow-trigger push
```

Deploy by the `@sha256:...` digest, not a tag. Each release's workflow summary
prints the digest and the base `cosign verify` command; add
`--certificate-github-workflow-ref refs/heads/main` and
`--certificate-github-workflow-trigger push` (as shown above) to pin verification
to `main` push releases.

## License

Apache-2.0. The bundled `purple-mcp` is MIT-licensed by SentinelOne.
