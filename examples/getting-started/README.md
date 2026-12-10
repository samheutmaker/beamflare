# Getting Started with Beamflare

Run a full-featured Cloudflare Worker (Durable Objects with SQLite + KV + Durable Alarms, Workers KV, R2, Rate Limits, Cron Triggers, and SSE Streaming) natively on Erlang/OTP 29 BEAM in under 5 minutes.

## Prerequisites

- **Erlang/OTP 29+** (`brew install erlang`)
- **`tsbeam` / `sunbeam`** (`brew install ifharry/tap/tsbeam`)
- **Node.js 20+** and `npm install` run in the `beamflare` repo root

---

## Step 1: Copy `.dev.vars` and launch `beamflare dev`

From the `beamflare` repository root:

```bash
cp examples/getting-started/.dev.vars.example examples/getting-started/.dev.vars

node bin/beamflare.mjs dev --port 8787 --dir examples/getting-started
```

Wait ~7 seconds for `wrangler` + `tsbeam build` to compile your Worker into `.beam` bytecode. You'll see:

```text
[beamflare dev] Worker    : http://127.0.0.1:8787
[beamflare dev] Dashboard : http://127.0.0.1:8787/__beamflare/dashboard
[beamflare dev] Metrics   : http://127.0.0.1:8787/metrics
```

Open **http://127.0.0.1:8787** in your browser to use the interactive starter UI, or test via `curl` below.

---

## Step 2: Exercise Every Runtime Feature

### 1. Health check & live `.dev.vars` secrets
```bash
curl -s http://127.0.0.1:8787/health
# {"status":"ok","env":"local","welcome":"Hello from Beamflare on Erlang/OTP 29 BEAM!"}
```

Edit `WELCOME_MESSAGE` in `examples/getting-started/.dev.vars` and re-run `curl` — secrets reload live in **0ms** without recompiling.

### 2. Durable Object RPC (SQLite + KV + Durable Alarm)
```bash
curl -s -X POST http://127.0.0.1:8787/api/rooms/demo/increment \
  -H "Content-Type: application/json" \
  -d '{"delta":1,"note":"first event"}'

curl -s http://127.0.0.1:8787/api/rooms/demo
```

### 3. Inspect live DO state & fire its future alarm immediately
```bash
# Inspect live KV keys, SQLite `events` rows, and pending alarm:
node bin/beamflare.mjs inspect COUNTER_ROOM demo --url http://127.0.0.1:8787 --token beamflare-dev-token

# Fire the 30s-future alarm right now instead of waiting:
node bin/beamflare.mjs inspect COUNTER_ROOM demo --trigger-alarm --url http://127.0.0.1:8787 --token beamflare-dev-token
```

You can also click the `COUNTER_ROOM` row inside **http://127.0.0.1:8787/__beamflare/dashboard** to inspect KV/SQLite state and click **Fire Alarm** in the UI.

### 4. Zero-buffering Server-Sent Events (SSE)
```bash
curl -N http://127.0.0.1:8787/api/stream
```
Tokens stream incrementally every 120ms (`Transfer-Encoding: chunked`). Press `Ctrl+C` mid-stream and `request.signal` fires `abort` immediately on the BEAM server.

### 5. Workers KV & R2 storage
```bash
curl -s -X PUT http://127.0.0.1:8787/api/kv/hello -d "from-quepaxa-kv"
curl -s http://127.0.0.1:8787/api/kv/hello

curl -s -X PUT http://127.0.0.1:8787/api/files/notes.txt -d "stored-in-r2"
curl -s http://127.0.0.1:8787/api/files/notes.txt
```

### 6. Edit code & watch zero-downtime hot reload + instant rollback
Edit `examples/getting-started/src/index.ts` (for example, change `"status": "ok"` in `/health` to `"status": "ok-v2"`). `beamflare dev` automatically recompiles and hot-swaps `.beam` bytecode with zero downtime.

Roll back to v1 in ~12ms (no recompile):
```bash
node bin/beamflare.mjs versions beamflare-getting-started --url http://127.0.0.1:8787
node bin/beamflare.mjs rollback beamflare-getting-started 1 --url http://127.0.0.1:8787 --token beamflare-dev-token
```

---

## Step 3: Deploy to a 3-Node Cluster with Official `wrangler`

Boot a 3-node cluster with Docker Compose:

```bash
docker compose up --build
```

Deploy this exact starter app onto the cluster using official `wrangler`:

```bash
cd examples/getting-started
CLOUDFLARE_API_BASE_URL=http://127.0.0.1:8781/client/v4 \
CLOUDFLARE_ACCOUNT_ID=00000000000000000000000000000000 \
CLOUDFLARE_API_TOKEN=beamflare-local-token \
npx wrangler deploy
```

Now hit Node 1 (`:8781`), Node 2 (`:8782`), and Node 3 (`:8783`) — all three serve your app, route Durable Object calls over Distributed Erlang (`disterl`), replicate state via QuePaxa + per-node DETS, and survive killing any node (`docker compose kill beamflare-1`) with zero data loss.
