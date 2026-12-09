# `beamflare`

**Self-hosted Cloudflare Workers & Durable Objects on the Erlang/OTP 29 BEAM.**

Built on [`tsbeam`](https://github.com/ifharry/tsbeam) and [`@tsbeam/effect`](https://github.com/samheutmaker/tsbeam-effect) (Effect v4). Run real, unmodified Cloudflare Durable Objects projects—with per-object embedded SQLite (`storage.sql.exec`), KV storage, Durable Alarms, RPC, RFC 6455 WebSockets + Hibernation, and multi-node Distributed Erlang (`disterl`) sharding & failover.

## Architecture

- **QuePaxa Consensus Engine (Cloudflare Meerkat, Nov 2026) on `ETS` + `otp:dets` + `disterl`:**
  - Every node runs a **QuePaxa Proposer + Recorder** (`beamflare_quepaxa_recorder` OTP `GenServer`) over Distributed Erlang.
  - **Phase 0 Leader Fast Path (1 RTT)** when the optional leader is healthy; seamless **Phase 0 → 1 → 2 Leaderless Slow Path (3 RTTs)** when the leader crashes or slows down—**zero leader elections, zero Raft timeouts, zero shared disk**.
  - **Hot reads from `ETS` (`ordered_set`)** (sub-microsecond lookups & ordered prefix scans) + **local durability in Erlang/OTP `otp:dets`** (each node persists only to its own local `.dets` disk log!).
  - Full `ctx.storage.sql.exec()` compatibility via deterministic SQL state-machine replay from the QuePaxa log (plus optional standalone `storageEngine: "sqlite"` mode).
- **One OTP `GenServer` per Durable Object** under an Effect-managed `DynamicSupervisor` (single-writer linearizable execution + `blockConcurrencyWhile` + durable alarms).
- **Rendezvous Hashing (`ShardRing`) + Distributed Erlang (`disterl`)**: Every node computes the exact same owner node for `(bindingName, objectId)` from live `Cluster` membership with zero coordinator hops. Remote `stub.fetch()` and Durable Object RPC route transparently over `disterl`; remote WebSocket upgrades transparently proxy to the owning node's live actor.
- **Zero-Shared-Disk Automatic Node Failover**: When a BEAM node (even the QuePaxa leader!) is `SIGKILL`'d, surviving nodes already hold every committed slot in their local `otp:dets` + `ETS`, immediately take over affected shards via Phase 2 QuePaxa decisions, and continue serving with zero data loss.

## Included Real Upstream Cloudflare Examples

1. `examples/cloudflare-hello-world-do/` — Upstream [`cloudflare/templates/hello-world-do-template`](https://github.com/cloudflare/templates/tree/main/hello-world-do-template) (`import { DurableObject } from "cloudflare:workers"`, `ctx.storage.sql.exec().one()`, DO RPC `stub.sayHello()`, `wrangler.json`).
2. `examples/cloudflare-chat-demo/` — Upstream [`cloudflare/workers-chat-demo`](https://github.com/cloudflare/workers-chat-demo) (`ChatRoom` + `RateLimiter` Durable Objects, `WebSocketPair`, `acceptWebSocket`, `serializeAttachment`, `storage.list`, HTML UI).
3. `examples/distributed-task-mesh/` — 3-node distributed production cluster showcasing SQLite counters, Durable Alarms (`setAlarm`/`alarm`), cross-node RPC, cross-node WebSocket ChatRoom, and automatic crash failover.

## Deploy Any Cloudflare Worker with Official `wrangler deploy`

Zero custom CLI needed — point Cloudflare's own `wrangler` CLI at your running `beamflare` cluster via `CLOUDFLARE_API_BASE_URL`:

```bash
# Terminal 1: start an empty beamflare server (or a multi-node cluster)
npm run serve

# Terminal 2: inside ANY Cloudflare Workers + Durable Objects repo
CLOUDFLARE_API_BASE_URL=http://127.0.0.1:8787/client/v4 \
CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
CLOUDFLARE_API_TOKEN=beamflare \
npx wrangler deploy
```

`beamflare` parses `wrangler`'s multipart upload (`metadata` + bundled ES modules), compiles it live to OTP 29 `.beam` bytecode via `tsbeam build`, hot-loads it via `HotReload`, and replicates the `.beam` modules to every peer node in your BEAM cluster with zero downtime.

## Live Cluster Control Plane & Official `wrangler tail`

Open `http://127.0.0.1:8781/__beamflare/dashboard` on any node in your cluster for real-time observability:
- Live BEAM node cards with **QuePaxa Phase 0 (1-RTT) vs Phase 2 (3-RTT)** decision ratio bar and `otp:dets` log slot counters.
- Interactive **Rendezvous Hash Shard Inspector** (`/__beamflare/shard?binding=...&name=...`) highlighting the exact owner node.
- Live **Active Durable Objects** & **Deployed Workers** tables aggregated across all nodes over `disterl` (`GET /__beamflare/cluster`).
- Real-time cluster-wide **Tail Stream** (`WS /__beamflare/events`, fanned out across nodes via OTP `pgBroadcast`).
- Official **`wrangler tail`** support (`WS /__beamflare/tail/:id`, `trace-v1` protocol):

```bash
CLOUDFLARE_API_BASE_URL=http://127.0.0.1:8781/client/v4 \
CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
CLOUDFLARE_API_TOKEN=beamflare \
npx wrangler tail
```

## Quickstart

```bash
npm install
npm run test:all        # runs ALL 9 verification suites end-to-end:
#   typecheck      — strict TypeScript check (0 errors)
#   test           — 5/5 single-node + QuePaxa + upstream Cloudflare DOs
#   test:spec      — 12/12 Cloudflare DO spec conformance (SQLite + QuePaxa)
#   test:security  — 8/8 bearer auth, 400/413/431 limits, trickle TCP, fault isolation
#   test:cluster   — 5/5 3-node QuePaxa + DETS + WS + zero-shared-disk SIGKILL failover
#   test:chaos     — Jepsen-lite 60x write storm + node crash/catch-up + full 3-node rolling restart
#   test:wrangler  — official `wrangler deploy` v1 + v2 zero-downtime deploy across 2 BEAM nodes
#   test:obs       — live Dashboard + cluster telemetry + cross-node `wrangler tail` E2E
#   test:load      — 400 concurrent requests across 100 Durable Objects on 3 QuePaxa nodes (0 errors)

npm run demo:chat       # run Cloudflare's Edge Chat app on http://127.0.0.1:8788
npm run demo:cluster    # launch a 3-node local cluster on :8781, :8782, :8783
docker compose up       # launch a 3-container multi-host cluster with isolated volumes
```

> Requires `tsbeam` with the ES2024 + runtime hot-path fixes in [ifharry/tsbeam#1](https://github.com/ifharry/tsbeam/pull/1) (pass `TSBEAM_RUNTIME_DIR=<path-to-tsbeam>/runtime`).
