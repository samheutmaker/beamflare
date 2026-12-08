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

## Quickstart

```bash
npm install
npm run typecheck       # strict TypeScript check (0 errors)
npm test                # 4/4 single-node + upstream Cloudflare DO tests
npm run test:cluster    # 5/5 3-node disterl cluster + WS + SIGKILL failover E2E tests
npm run demo:chat       # run Cloudflare's Edge Chat app on http://127.0.0.1:8788
npm run demo:cluster    # launch a 3-node local cluster on :8781, :8782, :8783
```

> Requires `tsbeam` with the ES2024 + runtime hot-path fixes in [ifharry/tsbeam#1](https://github.com/ifharry/tsbeam/pull/1) (pass `TSBEAM_RUNTIME_DIR=<path-to-tsbeam>/runtime`).
