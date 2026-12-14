/**
 * Fast Iteration Concurrency + Performance Gap Suite: Beamflare (OTP 29) vs workerd (C++/V8)
 *
 * Exercises all 4 tracked real-world gaps in a single self-contained Worker:
 *   1. `zod`          — Real Zod v4 concurrent schema construction + validation (catches `_zodDesc` race)
 *   2. `svelte`       — Real Svelte 5 sync SSR with setContext/getContext (catches `ssr_context` race)
 *   3. `svelte-async` — Real Svelte 5 async `.then()` SSR (SvelteKit 3 path + multicore scaling)
 *   4. `r2`           — R2 `list({ delimiter: "/" })` & `list({ prefix })` over 50 objects
 *   5. `ws`           — 2-client WebSocket fanout through SQLite Durable Object
 *
 * Usage:
 *   npm run bench:gaps                             # Full Beamflare vs workerd comparison
 *   npm run test:gaps                              # Beamflare-only strict correctness gate (~10s)
 *   node test/gaps-bench.mjs --beamflare-only --case zod
 *   node test/gaps-bench.mjs --save-baseline
 *   node test/gaps-bench.mjs --beamflare-only --profile svelte-async
 */
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import net from "node:net"
import os from "node:os"
import path from "node:path"

const args = process.argv.slice(2)
const hasFlag = (f) => args.includes(f)
const getOpt = (f, def = null) => {
  const i = args.indexOf(f)
  return i >= 0 && i + 1 < args.length ? args[i + 1] : def
}

const BEAMFLARE_ONLY = hasFlag("--beamflare-only")
const STRICT = hasFlag("--strict")
const SAVE_BASELINE = hasFlag("--save-baseline")
const ONLY_CASE = getOpt("--case", "all")
const PROFILE_CASE = getOpt("--profile", null)

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const FIXTURE_DIR = path.resolve(process.cwd(), "test/fixtures/gaps-worker")
const BASELINE_PATH = path.resolve(process.cwd(), "test/.gaps-baseline.json")

const WRANGLER_CANDIDATES = [
  process.env.WRANGLER_BIN,
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler",
  "/private/var/folders/vw/1g_pms550ws9gq21jd679fd40000gn/T/opencode/oss-gauntlet/domain-watcher/node_modules/.bin/wrangler",
  "/private/var/folders/vw/1g_pms550ws9gq21jd679fd40000gn/T/opencode/oss-gauntlet/nodewarden/node_modules/.bin/wrangler"
].filter(Boolean)
const WRANGLER_BIN = WRANGLER_CANDIDATES.find((p) => fs.existsSync(p))
if (!WRANGLER_BIN) {
  console.error("ERROR: Could not find wrangler binary. Set WRANGLER_BIN.")
  process.exit(1)
}

const BF_PORT = 18941
const WD_PORT = 18942
const NODE_NAME = `bf_gaps_${process.pid}@127.0.0.1`
const COOKIE = "bf_gaps_cookie"
const API_TOKEN = "bf-gaps-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const procs = []
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-gaps-"))

function cleanup() {
  for (const p of procs) {
    try {
      process.kill(-p.pid, "SIGKILL")
    } catch {}
  }
  try {
    fs.rmSync(tmpDir, { recursive: true, force: true })
  } catch {}
}
process.on("SIGINT", () => { cleanup(); process.exit(130) })
process.on("SIGTERM", () => { cleanup(); process.exit(143) })

const agent = new http.Agent({ keepAlive: true, maxSockets: 64 })
function httpReq(port, reqPath, method = "GET", body = null) {
  return new Promise((resolve) => {
    const t0 = performance.now()
    const headers = body
      ? { "content-type": "application/json", "content-length": Buffer.byteLength(body) }
      : {}
    const req = http.request(
      { hostname: "127.0.0.1", port, path: reqPath, method, headers, agent },
      (res) => {
        const chunks = []
        res.on("data", (c) => chunks.push(c))
        res.on("end", () =>
          resolve({
            status: res.statusCode || 0,
            ms: performance.now() - t0,
            body: Buffer.concat(chunks).toString("utf8")
          })
        )
      }
    )
    req.on("error", (e) =>
      resolve({ status: 0, ms: performance.now() - t0, body: String(e) })
    )
    if (body) req.end(body)
    else req.end()
  })
}

async function waitForHttp(url, timeoutMs = 45000) {
  const dl = Date.now() + timeoutMs
  while (Date.now() < dl) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(1500) })
      if (r.status > 0) {
        await r.arrayBuffer()
        return
      }
    } catch {}
    await sleep(150)
  }
  throw new Error(`Timed out waiting for ${url}`)
}

function getEtsStats() {
  const probe = `probe_${process.pid}_${Math.floor(Math.random() * 1e6)}@127.0.0.1`
  const r = spawnSync(
    "erl",
    [
      "-noshell",
      "-name",
      probe,
      "-setcookie",
      COOKIE,
      "-eval",
      `H = rpc:call('${NODE_NAME}', ets, info, [sunbeam_heap, size]),
       P = rpc:call('${NODE_NAME}', ets, info, [sunbeam_props, size]),
       E = rpc:call('${NODE_NAME}', ets, info, [sunbeam_arena_esc, size]),
       io:format("~p,~p,~p~n", [H, P, E]),
       halt().`
    ],
    { encoding: "utf8", timeout: 5000 }
  )
  const parts = (r.stdout || "").trim().split(",").map(Number)
  return {
    heap: Number.isFinite(parts[0]) ? parts[0] : 0,
    props: Number.isFinite(parts[1]) ? parts[1] : 0,
    esc: Number.isFinite(parts[2]) ? parts[2] : 0
  }
}

async function runHttpCase({ port, total, conc, makePath, verify, onWarmed }) {
  // Concurrent warmup (warms isolate pool & persistent_term caches just like workerd!)
  await Promise.all(Array.from({ length: conc }, (_, i) => httpReq(port, makePath(9000 + i))))
  await Promise.all(Array.from({ length: conc }, (_, i) => httpReq(port, makePath(9100 + i))))
  if (onWarmed) onWarmed()
  // Sequential c=1 sample (10 reqs) for scaling ratio
  const seqLats = []
  for (let i = 0; i < 10; i++) {
    const r = await httpReq(port, makePath(10000 + i))
    seqLats.push(r.ms)
  }
  const seqAvgMs = seqLats.reduce((a, b) => a + b, 0) / seqLats.length

  let ok = 0
  let badData = 0
  let next = 0
  const lats = []
  let sampleErr = null
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (next < total) {
        const idx = next++
        const r = await httpReq(port, makePath(idx))
        lats.push(r.ms)
        if (r.status === 200) {
          if (!verify || verify(idx, r.body)) ok++
          else {
            badData++
            if (!sampleErr) sampleErr = `data mismatch on idx=${idx}: ${r.body.slice(0, 120)}`
          }
        } else if (!sampleErr) {
          sampleErr = `status=${r.status}: ${r.body.slice(0, 120)}`
        }
      }
    })
  )
  const sec = (performance.now() - t0) / 1000
  lats.sort((a, b) => a - b)
  return {
    ok,
    badData,
    total,
    rps: total / sec,
    p50: lats[Math.floor(lats.length * 0.5)],
    p95: lats[Math.floor(lats.length * 0.95)],
    seqAvgMs,
    sampleErr
  }
}

function connectWs(port, wsPath) {
  return new Promise((resolve, reject) => {
    const key = crypto.randomBytes(16).toString("base64")
    const sock = net.createConnection(port, "127.0.0.1", () => {
      sock.setNoDelay(true)
      sock.write(
        `GET ${wsPath} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`
      )
    })
    let upgraded = false
    let buf = Buffer.alloc(0)
    const msgs = []
    let waiter = null
    const parse = () => {
      while (buf.length >= 2) {
        const b1 = buf[1]
        let len = b1 & 0x7f
        let off = 2
        if (len === 126) {
          if (buf.length < 4) break
          len = buf.readUInt16BE(2)
          off = 4
        } else if (len === 127) {
          if (buf.length < 10) break
          len = Number(buf.readBigUInt64BE(2))
          off = 10
        }
        if (buf.length < off + len) break
        const payload = buf.subarray(off, off + len).toString("utf8")
        buf = buf.subarray(off + len)
        if (waiter) {
          const w = waiter
          waiter = null
          w(payload)
        } else {
          msgs.push(payload)
        }
      }
    }
    sock.on("data", (d) => {
      buf = Buffer.concat([buf, d])
      if (!upgraded) {
        const idx = buf.indexOf("\r\n\r\n")
        if (idx >= 0) {
          upgraded = true
          buf = buf.subarray(idx + 4)
          parse()
          resolve({
            send(str) {
              const p = Buffer.from(str, "utf8")
              const mask = crypto.randomBytes(4)
              const hdrLen = p.length < 126 ? 6 : 8
              const f = Buffer.allocUnsafe(hdrLen + p.length)
              f[0] = 0x81
              let off = 2
              if (p.length < 126) f[1] = 0x80 | p.length
              else {
                f[1] = 0x80 | 126
                f.writeUInt16BE(p.length, 2)
                off = 4
              }
              mask.copy(f, off)
              off += 4
              for (let i = 0; i < p.length; i++) f[off + i] = p[i] ^ mask[i & 3]
              sock.write(f)
            },
            nextMsg() {
              if (msgs.length) return Promise.resolve(msgs.shift())
              return new Promise((r, rej) => {
                const t = setTimeout(() => rej(new Error("WS nextMsg timeout (5s)")), 5000)
                waiter = (v) => { clearTimeout(t); r(v) }
              })
            },
            close() { sock.destroy() }
          })
        }
      } else {
        parse()
      }
    })
    sock.on("error", reject)
  })
}

async function runWsCase(port, count = 200) {
  const room = `room_${Date.now()}_${Math.floor(Math.random() * 1e5)}`
  const c1 = await connectWs(port, `/ws/${room}`)
  const c2 = await connectWs(port, `/ws/${room}`)
  await Promise.all([c1.nextMsg(), c2.nextMsg()]) // "ready"
  for (let i = 0; i < 5; i++) {
    c1.send(JSON.stringify({ type: "add", id: `w${i}`, user: "warm", content: "hi" }))
    await Promise.all([c1.nextMsg(), c2.nextMsg()])
  }
  let ok = 0
  const lats = []
  const t0 = performance.now()
  for (let i = 0; i < count; i++) {
    const id = `m${i}`
    const m0 = performance.now()
    c1.send(JSON.stringify({ type: "add", id, user: "sam", content: `hello-${i}` }))
    const [r1, r2] = await Promise.all([c1.nextMsg(), c2.nextMsg()])
    lats.push(performance.now() - m0)
    if (r1.includes(`"id":"${id}"`) && r2.includes(`"id":"${id}"`)) ok++
  }
  const sec = (performance.now() - t0) / 1000
  c1.close()
  c2.close()
  const countRes = await httpReq(port, `/ws/${room}`)
  const persisted = JSON.parse(countRes.body).count
  lats.sort((a, b) => a - b)
  return {
    ok: persisted === count + 5 ? ok : 0,
    badData: persisted === count + 5 ? 0 : 1,
    total: count,
    rps: count / sec,
    p50: lats[Math.floor(lats.length * 0.5)],
    p95: lats[Math.floor(lats.length * 0.95)],
    seqAvgMs: (sec * 1000) / count,
    sampleErr: persisted === count + 5 ? null : `persisted=${persisted} expected=${count + 5}`
  }
}

const shouldRun = (name) => ONLY_CASE === "all" || ONLY_CASE === name

async function main() {
  const prevBaseline = fs.existsSync(BASELINE_PATH)
    ? JSON.parse(fs.readFileSync(BASELINE_PATH, "utf8"))
    : null

  const bfData = path.join(tmpDir, "bf-data")
  fs.mkdirSync(bfData, { recursive: true })

  const bf = spawn(
    "sunbeam",
    ["run", "--name", NODE_NAME, "--cookie", COOKIE, "src/server.ts"],
    {
      cwd: process.cwd(),
      env: {
        ...process.env,
        SUNBEAM_RUNTIME_DIR,
        HOST: "127.0.0.1",
        PORT: String(BF_PORT),
        DATA_DIR: bfData,
        STORAGE_ENGINE: "sqlite",
        BEAMFLARE_API_TOKEN: API_TOKEN
      },
      stdio: ["ignore", "pipe", "pipe"],
      detached: true
    }
  )
  bf.stderr.on("data", (d) => {
    const s = d.toString()
    if (s.includes("ERROR") || s.includes("CRASH")) process.stderr.write(`[BF] ${s}`)
  })
  procs.push(bf)

  if (!BEAMFLARE_ONLY) {
    const wd = spawn(
      WRANGLER_BIN,
      ["dev", "--port", String(WD_PORT), "--ip", "127.0.0.1", "--inspector-port", "0"],
      {
        cwd: FIXTURE_DIR,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    procs.push(wd)
  }

  const waiters = [waitForHttp(`http://127.0.0.1:${BF_PORT}/__beamflare/status`)]
  if (!BEAMFLARE_ONLY) waiters.push(waitForHttp(`http://127.0.0.1:${WD_PORT}/health`))
  await Promise.all(waiters)

  // Deploy gaps-bench-worker to Beamflare via wrangler deploy
  const dep = spawnSync(WRANGLER_BIN, ["deploy"], {
    cwd: FIXTURE_DIR,
    env: {
      ...process.env,
      CLOUDFLARE_API_BASE_URL: `http://127.0.0.1:${BF_PORT}/client/v4`,
      CLOUDFLARE_ACCOUNT_ID: ACCOUNT_ID,
      CLOUDFLARE_API_TOKEN: API_TOKEN,
      WRANGLER_SEND_METRICS: "false"
    },
    encoding: "utf8",
    timeout: 120000
  })
  if (dep.status !== 0) {
    console.error("DEPLOY FAILED:\n", dep.stdout, dep.stderr)
    process.exit(1)
  }

  // Seed R2 bucket on active servers
  if (shouldRun("r2") || PROFILE_CASE === "r2") {
    await httpReq(BF_PORT, "/r2/seed")
    if (!BEAMFLARE_ONLY) await httpReq(WD_PORT, "/r2/seed")
  }

  // Optional OTP 29 tprof profiling mode
  if (PROFILE_CASE) {
    if (PROFILE_CASE === "ws") {
      // Profile 100 WS fanout messages directly with OTP 29 tprof!
      const probe = `profws_${process.pid}@127.0.0.1`
      const startProf = spawnSync("erl", [
        "-noshell", "-name", probe, "-setcookie", COOKIE, "-eval",
        `rpc:call('${NODE_NAME}', tprof, start, [#{type => time}]),
         rpc:call('${NODE_NAME}', tprof, enable_trace, [all]),
         rpc:call('${NODE_NAME}', tprof, set_pattern, ['_', '_', '_']),
         halt().`
      ], { encoding: "utf8", timeout: 10000 })
      const wsRes = await runWsCase(BF_PORT, 100)
      console.log(`WS profiled: ${wsRes.ok}/${wsRes.total} | ${wsRes.rps.toFixed(1)} msg/s | p50=${wsRes.p50.toFixed(2)}ms`)
      const stopProf = spawnSync("erl", [
        "-noshell", "-name", probe, "-setcookie", COOKIE, "-eval",
        `Raw = rpc:call('${NODE_NAME}', tprof, collect, []),
         rpc:call('${NODE_NAME}', tprof, disable_trace, [all]),
         rpc:call('${NODE_NAME}', tprof, stop, []),
         Insp = tprof:inspect(Raw, process, measurement),
         TotMap = lists:foldl(fun({_Pid, {time, _Tot, Rows}}, Acc) ->
           lists:foldl(fun({{M, F, A}, Calls, Us, _}, A2) ->
             maps:update_with({M, F, A}, fun({C, U}) -> {C + Calls, U + Us} end, {Calls, Us}, A2)
           end, Acc, Rows)
         end, #{}, maps:to_list(Insp)),
         Sorted = lists:reverse(lists:keysort(2, [{MFA, Us, C} || {MFA, {C, Us}} <- maps:to_list(TotMap)])),
         Grand = lists:sum([U || {_, U, _} <- Sorted]),
         io:format("tprof total=~.1fms~n", [Grand / 1000]),
         lists:foreach(fun({{M, F, A}, Us, C}) ->
           io:format("  ~6.2f%  ~8w us  ~7w calls (~5.2f us/c)  ~p:~p/~p~n", [Us * 100 / max(1, Grand), Us, C, Us / max(1, C), M, F, A])
         end, lists:sublist(Sorted, 20)),
         halt().`
      ], { encoding: "utf8", timeout: 15000 })
      console.log(stopProf.stdout)
      if (stopProf.stderr) console.error(stopProf.stderr)
      process.exit(0)
    }
    const pathMap = {
      zod: "/zod?id=1",
      svelte: "/svelte?id=1",
      "svelte-async": "/svelte-async?id=1",
      r2: "/r2/list?delimiter=/"
    }
    const targetPath = pathMap[PROFILE_CASE]
    if (!targetPath) {
      console.error(`Unknown --profile case '${PROFILE_CASE}'`)
      process.exit(1)
    }
    const prof = spawnSync(
      "node",
      [
        "test/profile-app.mjs",
        "--node", NODE_NAME,
        "--cookie", COOKIE,
        "--url", `http://127.0.0.1:${BF_PORT}${targetPath}`,
        "--c", "10",
        "--n", "100",
        "--profile-n", "20"
      ],
      { cwd: process.cwd(), stdio: "inherit", timeout: 90000 }
    )
    process.exit(prof.status || 0)
  }

  console.log("")
  console.log("==============================================================================")
  console.log(`  Beamflare Gaps Concurrency + Perf Suite (${BEAMFLARE_ONLY ? "Beamflare only" : "Beamflare vs workerd"})`)
  console.log("==============================================================================")

  const cases = [
    {
      name: "zod",
      label: "Zod v4 concurrent schema + parse (c=20)",
      run: (port, onWarmed) =>
        runHttpCase({
          port,
          total: 200,
          conc: 20,
          onWarmed,
          makePath: (i) => `/zod?id=${i}`,
          verify: (i, body) => {
            try {
              const j = JSON.parse(body)
              return j.ok === true && j.id === String(i)
            } catch {
              return false
            }
          }
        })
    },
    {
      name: "svelte",
      label: "Svelte 5 sync SSR + getContext (c=10)",
      run: (port, onWarmed) =>
        runHttpCase({
          port,
          total: 200,
          conc: 10,
          onWarmed,
          makePath: (i) => `/svelte?id=${i}`,
          verify: (i, body) => {
            const tag = `data-req="req-${i}"`
            if (!body.includes(tag) || !body.includes(`Dashboard req-${i}`)) return false
            // Verify zero cross-request context contamination across all 30 child rows!
            const matches = body.match(/data-req="req-\d+"/g) || []
            return matches.length === 31 && matches.every((m) => m === tag)
          }
        })
    },
    {
      name: "svelte-async",
      label: "Svelte 5 async .then() SSR (c=10)",
      run: (port, onWarmed) =>
        runHttpCase({
          port,
          total: 200,
          conc: 10,
          onWarmed,
          makePath: (i) => `/svelte-async?id=${i}`,
          verify: (i, body) => {
            const tag = `data-req="req-${i}"`
            const matches = body.match(/data-req="req-\d+"/g) || []
            return matches.length === 31 && matches.every((m) => m === tag)
          }
        })
    },
    {
      name: "r2",
      label: "R2 list(delimiter='/') over 50 objs (c=20)",
      run: (port, onWarmed) =>
        runHttpCase({
          port,
          total: 500,
          conc: 20,
          onWarmed,
          makePath: () => "/r2/list?delimiter=/",
          verify: (_i, body) => {
            try {
              const j = JSON.parse(body)
              return j.objects === 0 && j.prefixes === 5
            } catch {
              return false
            }
          }
        })
    },
    {
      name: "ws",
      label: "WS 2-client fanout + SQLite DO (200 msgs)",
      run: (port) => runWsCase(port, 200)
    }
  ]

  const results = {}
  let anyFailure = false

  for (const c of cases) {
    if (!shouldRun(c.name)) continue
    console.log(`\n  [${c.name}] ${c.label}`)

    let etsBefore = getEtsStats()
    const bfRes = await c.run(BF_PORT, () => { etsBefore = getEtsStats() })
    const etsAfter = getEtsStats()
    const heapPerReq = (etsAfter.heap - etsBefore.heap) / bfRes.total
    const escPerReq = (etsAfter.esc - etsBefore.esc) / bfRes.total

    const unit = c.name === "ws" ? "msg/s" : "req/s"
    const baseRps = prevBaseline?.[c.name]?.bf?.rps
    const baseDelta = baseRps ? ` (vs base ${(bfRes.rps / baseRps).toFixed(2)}x)` : ""
    const scaleNote =
      c.name !== "ws"
        ? ` | c1=${bfRes.seqAvgMs.toFixed(1)}ms`
        : ""
    console.log(
      `    beamflare : ${String(bfRes.ok).padStart(3)}/${bfRes.total} OK | ${bfRes.rps.toFixed(1).padStart(7)} ${unit} | p50=${bfRes.p50.toFixed(2)}ms p95=${bfRes.p95.toFixed(2)}ms${scaleNote} | heap=${heapPerReq >= 0 ? "+" : ""}${heapPerReq.toFixed(1)}/req esc=+${escPerReq.toFixed(1)}/req${baseDelta}`
    )
    if (bfRes.sampleErr) {
      console.log(`    [FAIL]    : ${bfRes.sampleErr}`)
    }
    if (bfRes.ok < bfRes.total || bfRes.badData > 0) anyFailure = true

    let wdRes = null
    if (!BEAMFLARE_ONLY) {
      wdRes = await c.run(WD_PORT)
      const ratio = bfRes.rps / wdRes.rps
      const verdict = ratio >= 1 ? `BEATS workerd ${ratio.toFixed(2)}x` : `behind workerd (${ratio.toFixed(2)}x)`
      console.log(
        `    workerd   : ${String(wdRes.ok).padStart(3)}/${wdRes.total} OK | ${wdRes.rps.toFixed(1).padStart(7)} ${unit} | p50=${wdRes.p50.toFixed(2)}ms p95=${wdRes.p95.toFixed(2)}ms | ${verdict}`
      )
    }
    results[c.name] = { bf: { ...bfRes, heapPerReq, escPerReq }, wd: wdRes }
  }

  if (SAVE_BASELINE) {
    fs.writeFileSync(BASELINE_PATH, JSON.stringify(results, null, 2) + "\n", "utf8")
    console.log(`\n  Saved baseline -> ${BASELINE_PATH}`)
  }

  console.log("\n==============================================================================")
  if (STRICT && anyFailure) {
    console.log("  GAPS STRICT CHECK FAILED (concurrency race or correctness mismatch detected)")
    process.exit(1)
  }
  console.log(`  Done (${anyFailure ? "correctness gaps detected — ready to fix!" : "ALL GAPS 100% CORRECT!"})`)
}

main()
  .catch((e) => {
    console.error(e)
    process.exitCode = 1
  })
  .finally(() => {
    cleanup()
    process.exit(process.exitCode || 0)
  })
