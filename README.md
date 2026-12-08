# `beamflare`

**Self-hosted Cloudflare Workers & Durable Objects on the Erlang/OTP 29 BEAM.**

Built on [`tsbeam`](https://github.com/ifharry/tsbeam) and [`@tsbeam/effect`](https://github.com/samheutmaker/tsbeam-effect) (Effect v4). Run real, unmodified Cloudflare Durable Objects projects—with per-object embedded SQLite (`storage.sql.exec`), KV storage, Durable Alarms, RPC, RFC 6455 WebSockets + Hibernation, and multi-node Distributed Erlang (`disterl`) sharding & failover.

## Architecture

- **One OTP `GenServer` per Durable Object** under an Effect-managed `DynamicSupervisor` (single-writer linearizable execution + `blockConcurrencyWhile`).
- **Embedded SQLite per Durable Object** via `tsbeam`'s native `libsqlite3` NIF (`node:sqlite` WAL mode), implementing both Cloudflare's KV API (`get`/`put`/`delete`/`list`/`transaction`) and SQLite API (`ctx.storage.sql.exec`).
- **Rendezvous Hashing (`ShardRing`) + Distributed Erlang (`disterl`)**: Every node computes the exact same owner node for `(bindingName, objectId)` from live `Cluster` membership with zero coordinator hops. Remote `stub.fetch()` and Durable Object RPC route transparently over `disterl` (`beamflare_node_router` GenServer); remote WebSocket upgrades transparently proxy to the owning node's live actor.
- **Automatic Node Failover**: When a BEAM node dies (`NodeDown`), surviving nodes automatically take ownership of affected shards and resume from persisted SQLite + re-armed alarms.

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
