#!/usr/bin/env node
/**
 * Automated Beamflare + Sunbeam OTP 29 Profiler & Health Detector
 *
 * Usage:
 *   npm run profile -- --url http://100.92.44.124:8787/ofrep/v1/evaluate/flags \
 *     --node bf_mm@100.92.44.124 --cookie beamflare_sam_wave20 \
 *     --method POST --header "Host: flags.beamflare.ts" \
 *     --header "Authorization: Bearer ..." --body '{"context":{}}' \
 *     --requests 200 --concurrency 10
 */
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import http from "node:http"
import { URL } from "node:url"

function parseArgs(argv) {
  const opts = {
    url: "",
    node: "",
    cookie: "beamflare",
    method: "GET",
    headers: {},
    body: null,
    requests: 200,
    concurrency: 10,
    tprofMs: 1000
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]
    if (a === "--url") opts.url = argv[++i]
    else if (a === "--node") opts.node = argv[++i]
    else if (a === "--cookie") opts.cookie = argv[++i]
    else if (a === "--method" || a === "-X") opts.method = argv[++i].toUpperCase()
    else if (a === "--body" || a === "-d") opts.body = argv[++i]
    else if (a === "--requests" || a === "-n") opts.requests = Math.max(1, parseInt(argv[++i], 10) || 200)
    else if (a === "--concurrency" || a === "-c") opts.concurrency = Math.max(1, parseInt(argv[++i], 10) || 10)
    else if (a === "--tprof-ms") opts.tprofMs = Math.max(200, parseInt(argv[++i], 10) || 1000)
    else if (a === "--header" || a === "-H") {
      const raw = argv[++i] || ""
      const idx = raw.indexOf(":")
      if (idx > 0) {
        opts.headers[raw.slice(0, idx).trim().toLowerCase()] = raw.slice(idx + 1).trim()
      }
    }
  }
  if (!opts.url) {
    console.error("Usage: node test/profile-app.mjs --url <http://...> --node <name@host> [--cookie <c>] [--method GET|POST] [-H 'K: V'] [-d '{}'] [-n 200] [-c 10]")
    process.exit(2)
  }
  return opts
}

function makeRequester(opts) {
  const u = new URL(opts.url)
  const agent = new http.Agent({ keepAlive: true, maxSockets: Math.max(32, opts.concurrency * 2) })
  const baseHeaders = { ...opts.headers }
  if (opts.body !== null) {
    if (!baseHeaders["content-type"]) baseHeaders["content-type"] = "application/json"
    baseHeaders["content-length"] = Buffer.byteLength(opts.body)
  }
  return {
    agent,
    once() {
      return new Promise((resolve) => {
        const t0 = performance.now()
        const req = http.request(
          {
            hostname: u.hostname,
            port: Number(u.port || 80),
            path: u.pathname + u.search,
            method: opts.method,
            headers: baseHeaders,
            agent
          },
          (res) => {
            let bytes = 0
            res.on("data", (c) => { bytes += c.length })
            res.on("end", () => resolve({ status: res.statusCode || 0, ms: performance.now() - t0, bytes }))
          }
        )
        req.on("error", () => resolve({ status: 0, ms: performance.now() - t0, bytes: 0 }))
        if (opts.body !== null) req.end(opts.body)
        else req.end()
      })
    }
  }
}

function erlHostFor(nodeName) {
  const at = nodeName.indexOf("@")
  return at >= 0 ? nodeName.slice(at + 1) : "127.0.0.1"
}

function erlRpcEval(targetNode, cookie, erlCode) {
  const host = erlHostFor(targetNode)
  const myName = `bfprof_${crypto.randomBytes(3).toString("hex")}@${host}`
  const r = spawnSync(
    "erl",
    ["-name", myName, "-setcookie", cookie, "-noshell", "-eval", erlCode],
    { encoding: "utf8", timeout: 20000 }
  )
  return { status: r.status, stdout: r.stdout || "", stderr: r.stderr || "" }
}

function snapshotNode(targetNode, cookie) {
  const res = erlRpcEval(
    targetNode,
    cookie,
    `N = '${targetNode}',
     true = net_kernel:connect_node(N),
     A = rpc:call(N, persistent_term, get, [{sunbeam_pt, cache_atomics}, undefined]),
     Atomics = case A of undefined -> []; _ -> [rpc:call(N, atomics, get, [A, I]) || I <- lists:seq(1, 11)] end,
     Snap = rpc:call(N, persistent_term, get, [{sunbeam_pt, global_snap}, missing]),
     SnapKeys = case Snap of missing -> -1; M when is_map(M) -> map_size(M); _ -> -1 end,
     ConstCompiled = try rpc:call(N, sunbeam_const, compiled, []) catch _:_ -> false end,
     All = rpc:call(N, ets, all, []),
     ReqArenas = length([T || T <- All, rpc:call(N, ets, info, [T, name]) =:= sunbeam_req_arena]),
     Sz = fun(T) -> case rpc:call(N, ets, info, [T, size]) of Int when is_integer(Int) -> Int; _ -> 0 end end,
     MemKb = fun(T) -> case rpc:call(N, ets, info, [T, memory]) of Int when is_integer(Int) -> (Int * 8) div 1024; _ -> 0 end end,
     io:format("JSON:{\\"atomics\\":~p,\\"global_snap_keys\\":~p,\\"const_compiled\\":~p,\\"total_ets\\":~p,\\"req_arenas\\":~p,\\"heap\\":~p,\\"heap_kb\\":~p,\\"props\\":~p,\\"arr_elems\\":~p,\\"arena_esc\\":~p,\\"arena_esc_kb\\":~p}~n",
       [Atomics, SnapKeys, ConstCompiled, length(All), ReqArenas, Sz(sunbeam_heap), MemKb(sunbeam_heap), Sz(sunbeam_props), Sz(sunbeam_arr_elems), Sz(sunbeam_arena_esc), MemKb(sunbeam_arena_esc)]),
     halt().`
  )
  const line = res.stdout.split("\n").find((l) => l.startsWith("JSON:"))
  if (!line) throw new Error(`Failed to inspect node ${targetNode}: ${res.stdout} ${res.stderr}`)
  return JSON.parse(line.slice(5))
}

function runTprof(targetNode, cookie, tprofMs, driveFn) {
  return new Promise((resolve, reject) => {
    const host = erlHostFor(targetNode)
    const myName = `bftprof_${crypto.randomBytes(3).toString("hex")}@${host}`
    const erl = spawn(
      "erl",
      [
        "-name", myName, "-setcookie", cookie, "-noshell", "-eval",
        `N = '${targetNode}',
         true = net_kernel:connect_node(N),
         rpc:call(N, tprof, start, [#{type => call_time}]),
         rpc:call(N, tprof, enable_trace, [all]),
         rpc:call(N, tprof, set_pattern, ['_', '_', '_']),
         io:format("TPROF_READY~n"),
         timer:sleep(${tprofMs + 250}),
         Raw = rpc:call(N, tprof, collect, []),
         rpc:call(N, tprof, disable_trace, [all]),
         rpc:call(N, tprof, stop, []),
         #{all := {call_time, TotalTime, Rows}} = tprof:inspect(Raw, total, measurement),
         Clean = [R || {M, _, _, _, _, _} = R <- Rows, M =/= tprof, M =/= trace, M =/= erts_internal],
         TopFns = lists:sublist(lists:reverse(Clean), 25),
         ByMod = lists:foldl(fun({M, _, C, T, _, _}, Acc) ->
           {C0, T0} = maps:get(M, Acc, {0, 0}), Acc#{M => {C0 + C, T0 + T}}
         end, #{}, Clean),
         TopMods = lists:sublist(lists:reverse(lists:keysort(2, [{M, T, C} || {M, {C, T}} <- maps:to_list(ByMod)])), 12),
         io:format("TPROF_TOTAL=~p~n", [TotalTime]),
         lists:foreach(fun({M, T, C}) ->
           io:format("MOD|~6.2f|~w|~w|~p~n", [T * 100.0 / max(1, TotalTime), T, C, M])
         end, TopMods),
         lists:foreach(fun({M, {F, A}, C, T, Us, Pct}) ->
           io:format("FN|~6.2f|~w|~w|~.2f|~p:~p/~p~n", [Pct, T, C, Us, M, F, A])
         end, TopFns),
         halt().`
      ],
      { stdio: ["ignore", "pipe", "pipe"] }
    )
    let out = ""
    let err = ""
    let started = false
    erl.stdout.on("data", (d) => {
      const s = d.toString()
      out += s
      if (!started && s.includes("TPROF_READY")) {
        started = true
        void driveFn()
      }
    })
    erl.stderr.on("data", (d) => { err += d.toString() })
    erl.on("close", (code) => {
      if (code !== 0) return reject(new Error(`tprof exited ${code}: ${err}`))
      const totalLine = out.split("\n").find((l) => l.startsWith("TPROF_TOTAL="))
      const totalUs = totalLine ? parseInt(totalLine.slice(12), 10) : 0
      const mods = out.split("\n").filter((l) => l.startsWith("MOD|")).map((l) => {
        const [, pct, us, calls, mod] = l.split("|")
        return { pct: Number(pct.trim()), us: Number(us), calls: Number(calls), mod }
      })
      const fns = out.split("\n").filter((l) => l.startsWith("FN|")).map((l) => {
        const [, pct, us, calls, usPerCall, mfa] = l.split("|")
        return { pct: Number(pct.trim()), us: Number(us), calls: Number(calls), usPerCall: Number(usPerCall), mfa }
      })
      resolve({ totalUs, mods, fns })
    })
  })
}

function sampleLargeEtsKeys(targetNode, cookie, driveOne) {
  return new Promise((resolve) => {
    const host = erlHostFor(targetNode)
    const myName = `bfets_${crypto.randomBytes(3).toString("hex")}@${host}`
    const erl = spawn(
      "erl",
      [
        "-name", myName, "-setcookie", cookie, "-noshell", "-eval",
        `N = '${targetNode}',
         true = net_kernel:connect_node(N),
         Self = self(),
         spawn(N, fun() ->
           erlang:trace(all, true, [call, {tracer, self()}]),
           erlang:trace_pattern({ets, lookup, 2}, true, [local]),
           Self ! ready,
           Loop = fun F(N0, Acc) when N0 >= 4000 -> Acc;
                      F(N0, Acc) ->
                        receive
                          {trace, _, call, {ets, lookup, [Tab, Key]}} ->
                            F(N0 + 1, maps:update_with({Tab, Key}, fun(X) -> X + 1 end, 1, Acc))
                        after 400 -> Acc
                        end
                  end,
           Keys = Loop(0, #{}),
           erlang:trace(all, false, [call]),
           erlang:trace_pattern({ets, lookup, 2}, false, [local]),
           Top = lists:sublist(lists:reverse(lists:keysort(2, maps:to_list(Keys))), 10),
           Details = lists:map(fun({{Tab, K}, Cnt}) ->
             Sz = try case ets:lookup(Tab, K) of [Row] -> erts_debug:flat_size(Row); _ -> 0 end catch _:_ -> -1 end,
             {Tab, K, Cnt, Sz}
           end, Top),
           Self ! {done, Details}
         end),
         receive ready -> io:format("ETS_READY~n") end,
         receive {done, Details} ->
           lists:foreach(fun({Tab, K, Cnt, Sz}) ->
             io:format("KEY|~p|~p|~p|~p~n", [Tab, K, Cnt, Sz])
           end, Details)
         after 4000 -> ok
         end,
         halt().`
      ],
      { stdio: ["ignore", "pipe", "pipe"] }
    )
    let out = ""
    erl.stdout.on("data", (d) => {
      const s = d.toString()
      out += s
      if (s.includes("ETS_READY")) void driveOne()
    })
    erl.on("close", () => {
      const rows = out.split("\n").filter((l) => l.startsWith("KEY|")).map((l) => {
        const [, tab, key, cnt, words] = l.split("|")
        return { tab, key, cnt: Number(cnt), words: Number(words) }
      })
      resolve(rows)
    })
  })
}

async function main() {
  const opts = parseArgs(process.argv.slice(2))
  const req = makeRequester(opts)

  console.log("\n======================================================================")
  console.log(`  Beamflare + Sunbeam Automated Profiler`)
  console.log(`  Target : ${opts.method} ${opts.url}`)
  if (opts.node) console.log(`  Node   : ${opts.node}`)
  console.log("======================================================================\n")

  // Warmup
  const first = await req.once()
  for (let i = 0; i < 9; i++) await req.once()

  const before = opts.node ? snapshotNode(opts.node, opts.cookie) : null

  // Sequential latency (c=1)
  const seqN = Math.min(30, opts.requests)
  const seqT0 = performance.now()
  let seqOk = 0
  for (let i = 0; i < seqN; i++) {
    const r = await req.once()
    if (r.status >= 200 && r.status < 400) seqOk++
  }
  const seqAvgMs = (performance.now() - seqT0) / seqN

  // Concurrent throughput (c=concurrency)
  const lats = []
  let ok = 0, next = 0
  const concT0 = performance.now()
  await Promise.all(
    Array.from({ length: opts.concurrency }, async () => {
      while (next < opts.requests) {
        next++
        const r = await req.once()
        if (r.status >= 200 && r.status < 400) ok++
        lats.push(r.ms)
      }
    })
  )
  const concSec = (performance.now() - concT0) / 1000
  lats.sort((a, b) => a - b)
  const pct = (p) => lats[Math.min(lats.length - 1, Math.floor((p / 100) * lats.length))]

  console.log(`1. HTTP Performance (sample status=${first.status}, bytes=${first.bytes})`)
  console.log(`   Sequential (c=1):                 ${seqOk}/${seqN} OK | avg=${seqAvgMs.toFixed(2)}ms (${Math.round(1000 / seqAvgMs)} req/s)`)
  console.log(
    `   Concurrent (c=${opts.concurrency}, n=${opts.requests}):      ${ok}/${opts.requests} OK | ${(opts.requests / concSec).toFixed(1)} req/s | ` +
      `p50=${pct(50).toFixed(2)}ms  p95=${pct(95).toFixed(2)}ms  p99=${pct(99).toFixed(2)}ms`
  )

  if (!opts.node) {
    req.agent.destroy()
    return
  }

  const after = snapshotNode(opts.node, opts.cookie)
  const totalMeasuredReqs = seqN + opts.requests
  const dHeap = after.heap - before.heap
  const dProps = after.props - before.props
  const dEsc = after.arena_esc - before.arena_esc
  const dArenas = after.req_arenas - before.req_arenas
  const warnings = []

  console.log(`\n2. Sunbeam Cache & ETS Health (delta over ${totalMeasuredReqs} requests)`)
  console.log(`   cache_atomics  : [${after.atomics.join(", ")}]`)
  console.log(`   global_snap    : ${after.global_snap_keys} keys | const_compiled=${after.const_compiled}`)
  console.log(
    `   promoted       : protos=${after.atomics[6] ?? 0}  fns=${after.atomics[7] ?? 0}  ` +
      `ro_objs=${after.atomics[8] ?? 0}  ro_cells=${after.atomics[9] ?? 0}  ro_arrs=${after.atomics[10] ?? 0}`
  )
  console.log(
    `   ETS sizes      : heap=${after.heap} (${(after.heap_kb / 1024).toFixed(1)}MB, +${(dHeap / totalMeasuredReqs).toFixed(1)}/req) | ` +
      `props=${after.props} (+${(dProps / totalMeasuredReqs).toFixed(1)}/req) | ` +
      `arena_esc=${after.arena_esc} (${(after.arena_esc_kb / 1024).toFixed(1)}MB, +${(dEsc / totalMeasuredReqs).toFixed(1)}/req)`
  )
  console.log(`   ETS tables     : total=${after.total_ets} | sunbeam_req_arena=${after.req_arenas} (+${dArenas})`)

  if (after.global_snap_keys < 80) warnings.push(`global_snap evicted or degraded (${after.global_snap_keys} keys)`)
  if ((after.atomics[2] ?? 0) !== 0) warnings.push(`prototype promotion disabled (Atomics[3]=${after.atomics[2]})`)
  if (dArenas > totalMeasuredReqs * 0.5) warnings.push(`high sunbeam_req_arena table growth (+${dArenas} over ${totalMeasuredReqs} reqs)`)
  if (dHeap / totalMeasuredReqs > 50) warnings.push(`high global heap growth (+${(dHeap / totalMeasuredReqs).toFixed(1)} objs/req)`)

  // 3. OTP 29 tprof flamegraph
  let profReqs = 0
  const prof = await runTprof(opts.node, opts.cookie, opts.tprofMs, async () => {
    const t0 = performance.now()
    while (performance.now() - t0 < opts.tprofMs) {
      await req.once()
      profReqs++
    }
  })

  console.log(`\n3. OTP 29 tprof Breakdown (${profReqs} sequential reqs, total=${(prof.totalUs / 1000).toFixed(1)}ms)`)
  console.log(`   Top Modules:`)
  for (const m of prof.mods.slice(0, 10)) {
    console.log(`     ${m.pct.toFixed(2).padStart(6)}%  ${String(m.us).padStart(8)} us  ${String(m.calls).padStart(8)} calls  ${m.mod}`)
  }
  console.log(`   Top Functions:`)
  for (const f of prof.fns.slice(0, 15)) {
    console.log(
      `     ${f.pct.toFixed(2).padStart(6)}%  ${String(f.us).padStart(8)} us  ${String(f.calls).padStart(8)} calls ` +
        `(${f.usPerCall.toFixed(2).padStart(5)} us/c)  ${f.mfa}`
    )
  }

  const etsLookupFn = prof.fns.find((f) => f.mfa === "ets:lookup/2")
  if (etsLookupFn && etsLookupFn.usPerCall > 0.35) {
    warnings.push(`ets:lookup/2 avg is ${etsLookupFn.usPerCall.toFixed(2)} us/call (>0.35 us) — possible unpromoted large object!`)
    const bigKeys = await sampleLargeEtsKeys(opts.node, opts.cookie, () => req.once())
    if (bigKeys.length > 0) {
      console.log(`\n4. Sampled Hot ETS Keys (detecting bloated copies):`)
      for (const k of bigKeys) {
        console.log(`     ${k.tab.padEnd(20)} key=${k.key.padEnd(20)} cnt=${String(k.cnt).padEnd(5)} words=${k.words} (~${((k.words * 8) / 1024).toFixed(1)}KB)`)
      }
    }
  }

  console.log(`\nDiagnostics: ${warnings.length === 0 ? "ALL HEALTHY" : ""}`)
  for (const w of warnings) {
    console.log(`   [WARN] ${w}`)
  }
  console.log("")
  req.agent.destroy()
}

main().catch((err) => {
  console.error("PROFILE FAILED:", err)
  process.exit(1)
})
