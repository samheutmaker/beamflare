# `beamflare`

**Self-hosted Cloudflare Workers & Durable Objects runtime on Erlang/OTP 29 BEAM.**

Built on [`sunbeam` / `tsbeam`](https://github.com/ifharry/sunbeam) and [`@tsbeam/effect`](https://github.com/samheutmaker/tsbeam-effect) (Effect v4). Run unmodified Cloudflare Workers, Durable Objects, KV, R2, Queues/Crons, Tail Consumers, Streaming SSE, and WebSockets on your own infrastructure using official `wrangler deploy`, `wrangler secret`, and `wrangler tail`.

---

## Why Beamflare

- **Drop-in Cloudflare Workers compatibility** — Keep using official `wrangler` (`wrangler deploy`, `wrangler secret put|bulk`, `wrangler tail`, `wrangler versions list`) by pointing `CLOUDFLARE_API_BASE_URL` at your cluster.
- **QuePaxa Consensus on BEAM (zero shared disk, zero Raft leader timeouts)** — Modeled on Cloudflare's Meerkat/QuePaxa architecture: Phase 0 leader fast path (1 RTT) + seamless Phase 1–3 leaderless slow path (3 RTTs) backed by lock-free `ETS` hot tables + per-node local `otp:dets` logs over Distributed Erlang (`disterl`).
- **One OTP `GenServer` per Durable Object** — Single-writer linearizable execution under an Effect-managed `DynamicSupervisor`, with `blockConcurrencyWhile`, KV, embedded SQLite (`ctx.storage.sql.exec`), Durable Alarms, RPC, and RFC 6455 WebSocket Hibernation.
- **Full multi-tenant edge gateway** — Zero-buffering chunked SSE streaming (`ReadableStream` + `TransformStream`), `request.signal` client-disconnect abort (`enable_request_signal`), HTTP/1.1 Keep-Alive, persisted `Host` + path `RouteTable`, leader-elected Cron Triggers, and automatic `tail_consumers` fanout.
- **Production DevEx & Ops** — `beamflare dev` watch/hot-reload CLI with `.dev.vars` live secret sync, ~12ms cluster-wide `.beam` version rollback, live DO KV/SQLite/Alarm inspector, `/__beamflare/dashboard`, and Prometheus `/metrics`.

---

## Prerequisites

- **Erlang/OTP 29+** (`brew install erlang` on macOS)
- **`tsbeam` / `sunbeam`** (`brew install ifharry/tap/tsbeam` or build from [`ifharry/sunbeam`](https://github.com/ifharry/sunbeam))
- **Node.js 20+** (for `wrangler` CLI, `beamflare` CLI, and AST bundle normalization)

```bash
git clone https://github.com/samheutmaker/beamflare.git
cd beamflare
npm install
```

> If using a local checkout of `ifharry/sunbeam` (`main`), set `TSBEAM_RUNTIME_DIR=/path/to/sunbeam/runtime` (the Docker image bakes upstream `ifharry/sunbeam:main` and builds `tsbeam_nif.so` automatically).

---

## Quickstart

### 1. Local Development (`beamflare dev`)

Run `beamflare dev` inside **any** existing Cloudflare Worker project (with `wrangler.jsonc` / `wrangler.toml` and optional `.dev.vars`):

```bash
node /path/to/beamflare/bin/beamflare.mjs dev --env local --port 8787
# or if installed globally / linked (`npm link` in beamflare):
beamflare dev --env local --port 8787
```

What `beamflare dev` does automatically:
1. Boots a local BEAM node backed by a persistent `.beamflare/` directory (QuePaxa + DETS + SQLite).
2. Reads `.dev.vars` (and `.dev.vars.<env>`) and injects secrets via the Cloudflare Secrets API.
3. Compiles and hot-loads your Worker via `wrangler deploy`.
4. Watches `src/`, `wrangler.jsonc`, and `.dev.vars`:
   - Editing `.dev.vars` live-reloads secrets in **0ms** without recompiling.
   - Editing source files automatically rebuilds and hot-reloads `.beam` modules with zero downtime.
5. Opens your Worker at `http://127.0.0.1:8787`, Dashboard at `http://127.0.0.1:8787/__beamflare/dashboard`, and Prometheus metrics at `http://127.0.0.1:8787/metrics`.

### 2. Multi-Node Local Cluster + Official `wrangler deploy`

Start 2 (or 3+) BEAM nodes on localhost:

```bash
# Terminal 1 — Node 1 (:8781)
PORT=8781 HOST=127.0.0.1 DATA_DIR=/tmp/bf1 STORAGE_ENGINE=quepaxa \
  CLUSTER_PREFIX=bflocal_ BEAMFLARE_API_TOKEN=dev-token \
  tsbeam run --name bflocal_1@127.0.0.1 --cookie bf_cookie src/server.ts

# Terminal 2 — Node 2 (:8782)
PORT=8782 HOST=127.0.0.1 DATA_DIR=/tmp/bf2 STORAGE_ENGINE=quepaxa \
  CLUSTER_PREFIX=bflocal_ BEAMFLARE_API_TOKEN=dev-token \
  tsbeam run --name bflocal_2@127.0.0.1 --cookie bf_cookie src/server.ts
```

Deploy any Cloudflare Worker onto the cluster from **any** terminal (compiled `.beam` modules, secrets, routes, and cron schedules automatically replicate to all live peers over `disterl` and persist to each node's `DATA_DIR`):

```bash
cd /path/to/your-worker

# Optional: push secrets once to ANY node (auto-replicates cluster-wide, no pod restarts!)
curl -sf -X PUT \
  "http://127.0.0.1:8781/client/v4/accounts/00000000000000000000000000000000/workers/scripts/my-worker/secrets" \
  -H "Authorization: Bearer dev-token" \
  -H "Content-Type: application/json" \
  -d '[{"name":"ENVIRONMENT","text":"local"},{"name":"API_KEY","text":"secret-123"}]'

# Deploy with official unmodified wrangler
CLOUDFLARE_API_BASE_URL=http://127.0.0.1:8781/client/v4 \
CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
CLOUDFLARE_API_TOKEN=dev-token \
npx wrangler deploy
```

Stream live production logs with official `wrangler tail`:

```bash
CLOUDFLARE_API_BASE_URL=http://127.0.0.1:8781/client/v4 \
CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
CLOUDFLARE_API_TOKEN=dev-token \
npx wrangler tail --format pretty
```

### 3. Docker Compose (3-Node Cluster)

```bash
docker compose up --build
# Node 1: http://127.0.0.1:8781  (Dashboard: /__beamflare/dashboard)
# Node 2: http://127.0.0.1:8782
# Node 3: http://127.0.0.1:8783
```

### 4. Kubernetes (`k8s/statefulset.yaml`)

`k8s/statefulset.yaml` ships a ready-to-deploy 3-replica `StatefulSet` with:
- Headless Service (`beamflare-headless`) for Distributed Erlang `epmd` peer discovery across pods.
- Per-pod 10Gi PVC mounted at `/data` (holds `quepaxa.dets`, `deploys/`, `secrets.json`, `routes.json`, `schedules.json`, and optional local `r2/`).
- Readiness & liveness probes hitting `/__beamflare/status`.
- Zero-downtime pod replacement: restarted pods auto-restore from `/data`, and brand-new empty pods auto-sync all deployed `.beam` scripts, secrets, routes, and schedules from live peers via `GetDeployCatalog`.

```bash
kubectl create secret generic beamflare-secrets \
  --from-literal=erlang-cookie="$(openssl rand -hex 16)" \
  --from-literal=api-token="$(openssl rand -hex 24)"

kubectl apply -f k8s/statefulset.yaml
```

---

## Supported Cloudflare Workers APIs & Bindings

| Cloudflare Feature | Beamflare Implementation | Multi-Node Behavior |
|---|---|---|
| **Durable Objects** (`durable_objects`) | 1 OTP `GenServer` per DO under `DynamicSupervisor`; `idFromName`, `idFromString`, `newUniqueId`, `get`, RPC, `fetch`, `blockConcurrencyWhile` | Rendezvous Hash single-owner placement; transparent `disterl` routing + automatic failover |
| **DO Storage (KV + SQLite + Alarms)** | QuePaxa + `ETS` (`ordered_set`) + per-node `otp:dets` + SQLite (`ctx.storage.sql.exec`, `.one()`, `.raw()`, `.toArray()`, `CASE WHEN`, `RETURNING`, `WITHOUT ROWID`); `setAlarm`/`getAlarm`/`deleteAlarm`/`alarm()` | Strictly linearizable replication across all replicas; zero shared disk |
| **WebSockets + Hibernation** | `WebSocketPair`, `Response(..., { status: 101, webSocket })`, `ctx.acceptWebSocket(ws, tags)`, `getWebSockets(tag)`, `serializeAttachment`, RFC 6455 framing | Transparent TCP proxy to owning DO node |
| **Workers KV** (`kv_namespaces`) | `get`, `getWithMetadata`, `put` (`expiration`, `expirationTtl`, `metadata`), `delete`, `list` (`prefix`, `limit`) | Linearizably replicated via QuePaxa + DETS + ETS |
| **R2 Buckets** (`r2_buckets`) | `get`, `put`, `head`, `delete`, `list` (`prefix`, `limit`, `httpMetadata`, `customMetadata`) | AWS SigV4 S3/SeaweedFS/MinIO backend (`BEAMFLARE_R2_ENDPOINT`), or durable `<DATA_DIR>/r2/` fallback |
| **Hyperdrive** (`hyperdrive`) | `{ connectionString, host, port, user, password, database }` | Configured via `HYPERDRIVE_<NAME>_URL` or `DATABASE_URL` |
| **Service Bindings** (`services`) | `env.OTHER_WORKER.fetch(...)` | Direct in-VM zero-network dispatch to deployed peer script |
| **Rate Limits** (`ratelimits`) | `env.LIMITER.limit({ key })` | Lock-free ETS sliding window with automatic stale-bucket pruning |
| **Analytics Engine** (`analytics_engine_datasets`) | `env.ANALYTICS.writeDataPoint(...)` | Emits `analytics_point` onto `BeamflareEventBus` + optional `BEAMFLARE_ANALYTICS_WEBHOOK_URL` |
| **Version Metadata** (`version_metadata`) | `env.CF_VERSION_METADATA` (`{ id, tag, timestamp }`) | Auto-populated per deployment |
| **Cache API** (`globalThis.caches`) | `caches.default` + `caches.open(name)` (`match`, `put`, `delete`, `Cache-Control: max-age`) | Lock-free ETS cache |
| **Streaming SSE & Abort** | `ReadableStream` + `TransformStream` -> HTTP/1.1 `Transfer-Encoding: chunked`; `request.signal` (`enable_request_signal`) | Zero-buffering chunked writes; immediate `abort` + stream cancel on client TCP disconnect |
| **Host + Path Routing** (`routes` / `custom_domain`) | Cloudflare specificity ordering (exact host > wildcard host, longer prefix > shorter) | Persisted to `routes.json` + replicated over `disterl` |
| **Cron Triggers** (`triggers.crons`) | Standard 5-field UTC cron expressions (plus `@every <N>ms\|s`) invoking `scheduled(controller, env, ctx)` | Leader-elected via Rendezvous Hashing (fires **once** cluster-wide; automatic failover) |
| **Tail Consumers** (`tail_consumers`) | Automatic async dispatch of `CloudflareTraceItem[]` to consumer's `tail(events, env, ctx)` | Dispatched automatically after every producer request |
| **Workers Static Assets** (`assets` / `env.ASSETS`) | Full Wrangler Assets Upload API (`assets-upload-session` + `assets/upload`), `env.ASSETS.fetch()`, MIME types, `ETag`/`304`, immutable cache headers, `html_handling`, `not_found_handling`, `run_worker_first` | Persisted to `<DATA_DIR>/assets/` + replicated across all BEAM peers |
| **TanStack Start & Next.js** | Full React 19 SSR/RSC, Streaming `<Suspense>`, TanStack Server Functions (`@cloudflare/vite-plugin`), Next.js 15 App Router + Route Handlers (`@opennextjs/cloudflare`) | Multi-chunk `.beam` modules + static assets served across all nodes |
| **Workers Globals & `cloudflare:workers`** | `DurableObject`, `WorkerEntrypoint`, `WorkflowEntrypoint`, `RpcTarget`, `env`, `waitUntil`, `self`, `caches`, `scheduler.wait`, `Intl`, `WebSocketPair`, `ReadableStream.from`/`tee`, ES2024 Symbols & TypedArray methods | Isolated per-script OpenTelemetry global registry (`Symbol.for("opentelemetry.js.api.1")`) |

---

## CLI Reference (`beamflare`)

```bash
# Local dev server with .dev.vars sync + file-watch hot reload
beamflare dev [--env <env>] [--port 8787] [--dir .] [--data-dir .beamflare] [--token ...]

# Inspect cluster / node status, routes, and retained .beam versions
beamflare status [--url http://127.0.0.1:8787]
beamflare routes [--url http://127.0.0.1:8787]
beamflare versions <script> [--url http://127.0.0.1:8787]

# Instant cluster-wide rollback to a previous .beam version (~12ms, zero recompile)
beamflare rollback <script> [version] [--url http://127.0.0.1:8787] [--token ...]

# Live Durable Object inspector (KV keys, SQLite tables/rows, pending alarm) + manual alarm trigger
beamflare inspect <binding> <name-or-64hex> [--trigger-alarm] [--url ...] [--token ...]
```

---

## Control-Plane HTTP & WebSocket Endpoints

Endpoints marked **(auth)** require `Authorization: Bearer $BEAMFLARE_API_TOKEN` when `BEAMFLARE_API_TOKEN` is set.

| Endpoint | Description |
|---|---|
| `GET /__beamflare/dashboard` | Live web UI: cluster nodes, QuePaxa Phase 0/Phase 2 bar, shard inspector, DO KV/SQLite/Alarm inspector, Routes/Crons table, one-click Rollback, live tail stream |
| `GET /__beamflare/status` | Local node health, live peers, QuePaxa stats, deployed scripts, routes, crons, active DOs |
| `GET /__beamflare/cluster` | Aggregated telemetry across all live BEAM nodes over `disterl` |
| `GET /__beamflare/routes` | Active `Host` + path route table |
| `GET /__beamflare/shard?binding=B&name=N` | Rendezvous Hash shard owner lookup |
| `GET /__beamflare/versions/:script` | Retained `.beam` versions (up to 10) for `:script` |
| `POST /__beamflare/rollback/:script` **(auth)** | Instant cluster-wide `.beam` rollback (`{ "version": 1 }` or previous version by default) |
| `GET /__beamflare/inspect/:binding/:name` **(auth)** | Cross-node live DO inspection (KV entries, SQLite tables & rows, active WebSockets, pending alarm) |
| `POST /__beamflare/inspect/:binding/:name/trigger-alarm` **(auth)** | Immediately invoke `alarm()` on the owning BEAM node |
| `GET /metrics` (or `/__beamflare/metrics`) | Prometheus text exposition (`beamflare_http_requests_total`, latency histogram, DOs, hops, QuePaxa slots, cluster nodes, uptime) |
| `WS /__beamflare/events` | Real-time cluster-wide event stream (`pgBroadcast`) |
| `WS /__beamflare/tail/:id` | Official `wrangler tail` (`trace-v1` subprotocol) |
| `ANY /__worker/:script/*` | Direct script addressing (bypasses `Host` route table; ideal for testing multiple scripts on localhost) |
| `ANY /client/v4/*` **(auth)** | Cloudflare v4 API (`/scripts/:name`, `/versions`, `/deployments`, `/secrets`, `/schedules`, `/tails`, `/zones/:id/workers/routes`, `/domains/records`, `/r2/buckets`, `/storage/kv/namespaces`) |

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8787` | HTTP/WebSocket gateway port |
| `HOST` | `0.0.0.0` | Bind address |
| `ADVERTISE_HOST` | `127.0.0.1` | Hostname peers use for WebSocket proxying & `wrangler tail` URLs |
| `DATA_DIR` | `:memory:` | Persistent directory for `quepaxa.dets`, `deploys/`, `secrets.json`, `routes.json`, `schedules.json`, `r2/` |
| `STORAGE_ENGINE` | `quepaxa` | `quepaxa` (replicated ETS + DETS + QuePaxa) or `sqlite` (standalone) |
| `CLUSTER_STRATEGY` | auto | `none`, `local_epmd`, `epmd`, `gossip`, or `dns` |
| `CLUSTER_PREFIX` | — | Node name prefix for `local_epmd` auto-discovery (e.g. `bflocal_`) |
| `CLUSTER_HOSTS` | — | Comma-separated BEAM node names for `epmd` discovery (e.g. `bf1@host1,bf2@host2`) |
| `BEAMFLARE_API_TOKEN` | — | Bearer token protecting `/client/v4/*`, `/__beamflare/rollback/*`, and `/__beamflare/inspect/*` |
| `BEAMFLARE_R2_ENDPOINT` | — | S3 / SeaweedFS / MinIO endpoint URL for `r2_buckets` (per-bucket override: `R2_<BUCKET>_ENDPOINT`) |
| `BEAMFLARE_R2_REGION` | `us-east-1` | AWS SigV4 region for R2 S3 backend |
| `BEAMFLARE_R2_ACCESS_KEY_ID` | — | S3 access key (per-bucket override: `R2_<BUCKET>_ACCESS_KEY_ID`) |
| `BEAMFLARE_R2_SECRET_ACCESS_KEY` | — | S3 secret key (per-bucket override: `R2_<BUCKET>_SECRET_ACCESS_KEY`) |
| `HYPERDRIVE_<NAME>_URL` / `DATABASE_URL` | `postgres://...` | Postgres connection string exposed on `env.<NAME>` Hyperdrive binding |
| `BEAMFLARE_ANALYTICS_WEBHOOK_URL` | — | Optional HTTP sink for `AnalyticsEngine.writeDataPoint()` |
| `TSBEAM_RUNTIME_DIR` | — | Path to custom/upstream `sunbeam/runtime` directory |

---

## Architecture Overview

```
                    ┌─────────────────────────────────────────┐
  HTTP / SSE / WS ──▶  Gateway (node:net, HTTP/1.1 Keep-Alive │
  wrangler deploy   │  chunked SSE, request.signal, RFC 6455) │
                    └───────────────┬─────────────────────────┘
                                    │
          ┌─────────────────────────┼─────────────────────────┐
          ▼                         ▼                         ▼
   RouteTable (Host+Path)    WranglerApi (/client/v4)   Observability
   & CronScheduler           AST normalizer + tsbeam    Dashboard, /metrics,
   (Rendezvous leader)       build -> .beam HotReload   pgBroadcast, tail
          │                         │
          ▼                         ▼
 ┌────────────────────────────────────────────────────────────────────┐
 │  Beamflare Runtime (@tsbeam/effect: DynamicSupervisor + Cluster)   │
 │                                                                    │
 │  ┌──────────────────┐  disterl   ┌──────────────────────────────┐  │
 │  │ ShardRing        │◀──────────▶│ NodeRouter GenServer         │  │
 │  │ (Rendezvous Hash)│            │ (RPC, fetch, DeployBundle,   │  │
 │  └────────┬─────────┘            │  SyncSecret/Route/Schedule,  │  │
 │           ▼                      │  InspectDo, GetDeployCatalog)│  │
 │  ┌──────────────────┐            └──────────────────────────────┘  │
 │  │ DurableObject    │                                              │
 │  │ GenServer Actors │──▶ QuePaxa Consensus (Phase 0 / Phase 1–3)   │
 │  │ (1 actor per DO) │      ├── Hot RAM: ETS ordered_set + SQLite   │
 │  └──────────────────┘      └── Local WAL: per-node otp:dets        │
 └────────────────────────────────────────────────────────────────────┘
```

---

## Verification & Test Suites

Run all 12 built-in verification suites end-to-end:

```bash
npm run test:all
```

| Script | What It Verifies |
|---|---|
| `npm run typecheck` | Strict `tsc --noEmit` across the entire codebase |
| `npm test` | Upstream `cloudflare/hello-world-do-template`, `cloudflare/workers-chat-demo`, KV/SQLite/Alarms/QuePaxa unit tests |
| `npm run test:spec` | 12/12 Cloudflare DO spec conformance checks across both `sqlite` and `quepaxa` engines |
| `npm run test:security` | Bearer auth (401/200), malformed HTTP (400), oversized headers (431) & body (413), trickle TCP, DO fault isolation |
| `npm run test:cluster` | 3-node `disterl` mesh, cross-node DO RPC, Rendezvous sharding, 3-node WebSocket ChatRoom, `SIGKILL` zero-shared-disk failover |
| `npm run test:chaos` | Jepsen-lite 60-way write storm + node crash/catch-up + full 3-node rolling restart (110/110 writes, 0 lost, 0 split-brain) |
| `npm run test:wrangler` | Official `wrangler deploy` v1 + zero-downtime v2 upgrade replicated across 2 BEAM nodes |
| `npm run test:obs` | `/__beamflare/dashboard`, `/__beamflare/cluster`, WS `pgBroadcast` events, and live `wrangler tail` |
| `npm run test:prod` | Single-node secret replication, `SIGKILL` + disk auto-restore, joining 3rd pod auto-sync, QuePaxa KV, AWS SigV4 S3 R2 |
| `npm run test:track-a` | Zero-buffering SSE streaming (3ms first chunk), `request.signal` abort, HTTP/1.1 Keep-Alive, `Host`/path RouteTable, leader-elected crons, `tail_consumers` fanout |
| `npm run test:track-b` | Version history + ~12ms cluster-wide rollback, live DO KV/SQLite/Alarm inspector + manual alarm trigger, Prometheus `/metrics`, `beamflare dev` watch/hot-reload CLI |
| `npm run test:frameworks` | Real TanStack Start (`@cloudflare/vite-plugin`) & Next.js 15 App Router (`@opennextjs/cloudflare`) deployed via official `wrangler deploy` across 2 BEAM nodes (SSR, Streaming Suspense RSC, ServerFn, GET/POST Route Handlers, Workers Static Assets) |
| `npm run test:load` | 400 concurrent requests across 100 Durable Objects on a 3-node QuePaxa cluster (0 errors) |
| `npm run test:inference` | Deploys & tests 8 unmodified production Cloudflare Workers (Hono, Zod, Drizzle/`pg`, OTel, MCP SDK, 16-shard SQLite DOs, up to 6.3MB/22,800-fn bundles) via official `wrangler deploy` |

---

## Included Examples

- **`examples/getting-started/`** — Full starter app + [5-Minute Getting Started Guide](examples/getting-started/README.md) (`npm run demo:getting-started`: interactive UI, SQLite+KV+Alarm Durable Object, SSE streaming, KV, R2, Rate Limits, Cron, DO inspector & rollback)
- `examples/cloudflare-hello-world-do/` — Unmodified [`cloudflare/templates/hello-world-do-template`](https://github.com/cloudflare/templates/tree/main/hello-world-do-template) (`npm run demo:hello`)
- `examples/cloudflare-chat-demo/` — Unmodified [`cloudflare/workers-chat-demo`](https://github.com/cloudflare/workers-chat-demo) (`npm run demo:chat`)
- `examples/distributed-task-mesh/` — 3-node local QuePaxa cluster demo (`npm run demo:cluster`)

---

## Repository Layout

- `bin/beamflare.mjs` — Developer CLI (`dev`, `status`, `routes`, `versions`, `rollback`, `inspect`)
- `src/runtime/Beamflare.ts` — Core Effect v4 runtime orchestrating `Cluster`, `DynamicSupervisor`, QuePaxa, `NodeRouter`, `RouteTable`, `CronScheduler`, and `Gateway`
- `src/runtime/Gateway.ts` — Hardened `node:net` HTTP/1.1 (Keep-Alive + chunked SSE + `request.signal`) & RFC 6455 WebSocket gateway
- `src/runtime/DurableObjectActor.ts` — OTP `GenServer` wrapper per Durable Object (serialization, alarms, WebSocket hibernation, live inspection)
- `src/consensus/QuePaxa.ts` & `src/consensus/DetsLog.ts` — QuePaxa 4-phase consensus + per-node local `otp:dets` WAL
- `src/storage/ReplicatedStorage.ts` & `src/storage/SqliteStorage.ts` — QuePaxa+ETS+SQLite and standalone SQLite `DurableObjectStorage`
- `src/api/WranglerApi.ts` & `src/api/normalizeBundle.mjs` — Cloudflare v4 API + live `.beam` compilation & bundle AST normalizer
- `src/bindings/CloudflareBindings.ts` — Replicated KV, S3/SigV4 R2, RateLimit, Analytics Engine, Service Bindings, Cache API
- `src/routing/RouteTable.ts` & `src/runtime/CronScheduler.ts` — Host/path route matcher & leader-elected cron runner
- `src/observability/` — Live dashboard HTML, `pgBroadcast` event bus, Prometheus `/metrics`
- `Dockerfile`, `docker-compose.yml`, `k8s/statefulset.yaml` — Container & Kubernetes deployment manifests
