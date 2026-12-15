/**
 * Cloudflare Workers Cache API (`globalThis.caches`: `default` + `open()`)
 * Full Spec Conformance E2E + Head-to-Head Benchmark vs `workerd` (C++/V8)
 *
 * Usage:
 *   npm run test:cache       # Full spec conformance E2E via real `wrangler deploy`
 *   npm run bench:cache      # Spec conformance + head-to-head Beamflare vs workerd benchmark
 */
import assert from "node:assert/strict"
import { spawn, spawnSync } from "node:child_process"
import crypto from "node:crypto"
import fs from "node:fs"
import http from "node:http"
import os from "node:os"
import path from "node:path"

const SUNBEAM_RUNTIME_DIR =
  process.env.SUNBEAM_RUNTIME_DIR || process.env.TSBEAM_RUNTIME_DIR || path.resolve(process.cwd(), "../tsbeam/runtime")
const RUN_BENCH = process.argv.includes("--bench")

const BF_PORT = 18951
const WD_PORT = 18952
const COOKIE = "bf_cache_e2e_cookie"
const API_TOKEN = "bf-cache-e2e-token"
const ACCOUNT_ID = "00000000000000000000000000000000"

const WRANGLER_CANDIDATES = [
  process.env.WRANGLER_BIN,
  "/Users/sam/Desktop/inference/src/monorepo/inference/node_modules/.bin/wrangler",
  path.join(os.tmpdir(), "beamflare-platform-cache-v1/workflows-app/node_modules/.bin/wrangler")
].filter(Boolean)
const WRANGLER_BIN = WRANGLER_CANDIDATES.find((p) => fs.existsSync(p))
if (!WRANGLER_BIN) {
  console.error("ERROR: Could not find wrangler binary. Set WRANGLER_BIN.")
  process.exit(1)
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms))
const agent = new http.Agent({ keepAlive: true, maxSockets: 64 })

function reqHttp(port, reqPath, { method = "GET", headers = {}, body = null } = {}) {
  return new Promise((resolve) => {
    const t0 = performance.now()
    const hdrs = { ...headers }
    const buf = body !== null ? Buffer.from(body, "utf8") : null
    if (buf !== null) hdrs["content-length"] = buf.length
    const r = http.request({ hostname: "127.0.0.1", port, path: reqPath, method, headers: hdrs, agent }, (res) => {
      const chunks = []
      res.on("data", (c) => chunks.push(c))
      res.on("end", () =>
        resolve({
          status: res.statusCode || 0,
          headers: res.headers,
          ms: performance.now() - t0,
          body: Buffer.concat(chunks).toString("utf8")
        })
      )
    })
    r.on("error", () => resolve({ status: 0, headers: {}, ms: performance.now() - t0, body: "" }))
    if (buf !== null) r.end(buf)
    else r.end()
  })
}

async function waitForHttp(port, reqPath, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const r = await reqHttp(port, reqPath)
    if (r.status >= 200 && r.status < 500) return
    await sleep(120)
  }
  throw new Error(`Timed out waiting for http://127.0.0.1:${port}${reqPath}`)
}

async function benchHttp(port, total, conc, reqFactory) {
  await Promise.all(Array.from({ length: Math.min(conc, 16) }, (_, i) => {
    const opts = reqFactory(-1 - i)
    return reqHttp(port, opts.path, opts)
  }))
  let ok = 0
  let next = 0
  const lats = []
  const t0 = performance.now()
  await Promise.all(
    Array.from({ length: conc }, async () => {
      while (true) {
        const idx = next++
        if (idx >= total) break
        const opts = reqFactory(idx)
        const r = await reqHttp(port, opts.path, opts)
        if ((r.status >= 200 && r.status < 300) || r.status === 304) ok++
        lats.push(r.ms)
      }
    })
  )
  const sec = (performance.now() - t0) / 1000
  lats.sort((a, b) => a - b)
  return {
    ok,
    total,
    rps: total / sec,
    p50: lats[Math.floor(lats.length * 0.5)] || 0,
    p95: lats[Math.floor(lats.length * 0.95)] || 0
  }
}

const WORKER_SRC = `export default {
  async fetch(request) {
    const url = new URL(request.url);
    const cache = caches.default;

    if (url.pathname === "/health") {
      return Response.json({ ok: true });
    }

    if (url.pathname === "/spec/all") {
      const out = {};
      const u1 = "https://cache-spec.local/item-1";

      // 1. string / URL / Request key equivalence + CF-Cache-Status + Age
      await cache.put(
        new Request(u1),
        new Response("payload-v1", {
          headers: { "content-type": "text/plain", "cache-control": "public, max-age=60", etag: '"etag-1"' }
        })
      );
      const hitStr = await cache.match(u1);
      const hitUrl = await cache.match(new URL(u1));
      const hitReq = await cache.match(new Request(u1));
      out.keyEquiv = {
        str: hitStr ? { body: await hitStr.text(), cf: hitStr.headers.get("cf-cache-status"), age: hitStr.headers.get("age") } : null,
        url: hitUrl ? await hitUrl.text() : null,
        req: hitReq ? await hitReq.text() : null
      };

      // 2. Non-GET rejection on put() + ignoreMethod on match()/delete() + HEAD body stripping
      try {
        await cache.put(new Request(u1, { method: "POST" }), new Response("x", { headers: { "cache-control": "max-age=60" } }));
        out.putPostErr = null;
      } catch (e) {
        out.putPostErr = e.name;
      }
      const postMiss = await cache.match(new Request(u1, { method: "POST" }));
      const postHit = await cache.match(new Request(u1, { method: "POST" }), { ignoreMethod: true });
      const headHit = await cache.match(new Request(u1, { method: "HEAD" }), { ignoreMethod: true });
      out.methodHandling = {
        postMiss: postMiss === undefined,
        postHitBody: postHit ? await postHit.text() : null,
        headHitStatus: headHit ? headHit.status : null,
        headHitBodyLen: headHit ? (await headHit.text()).length : -1
      };

      // 3. 206 Partial Content, Vary: *, and bodyUsed rejections
      try {
        await cache.put("https://cache-spec.local/p206", new Response("x", { status: 206, headers: { "cache-control": "max-age=60" } }));
        out.put206Err = null;
      } catch (e) {
        out.put206Err = e.name;
      }
      try {
        await cache.put("https://cache-spec.local/vstar", new Response("x", { headers: { vary: "*", "cache-control": "max-age=60" } }));
        out.putVaryStarErr = null;
      } catch (e) {
        out.putVaryStarErr = e.name;
      }
      const usedRes = new Response("consumed", { headers: { "cache-control": "max-age=60" } });
      await usedRes.text();
      try {
        await cache.put("https://cache-spec.local/used", usedRes);
        out.putBodyUsedErr = null;
      } catch (e) {
        out.putBodyUsedErr = e.name;
      }

      // 4. Cache-Control directives (no-store, no-cache, private, bare, s-maxage > max-age=0, Expires)
      await cache.put("https://cache-spec.local/ns", new Response("ns", { headers: { "cache-control": "no-store, max-age=60" } }));
      await cache.put("https://cache-spec.local/nc", new Response("nc", { headers: { "cache-control": "no-cache, max-age=60" } }));
      await cache.put("https://cache-spec.local/priv", new Response("priv", { headers: { "cache-control": "private, max-age=60" } }));
      await cache.put("https://cache-spec.local/bare", new Response("bare"));
      await cache.put("https://cache-spec.local/sm", new Response("sm", { headers: { "cache-control": "max-age=0, s-maxage=60" } }));
      await cache.put("https://cache-spec.local/exp-fut", new Response("fut", { headers: { expires: new Date(Date.now() + 60000).toUTCString() } }));
      await cache.put("https://cache-spec.local/exp-past", new Response("past", { headers: { expires: new Date(Date.now() - 60000).toUTCString() } }));
      await cache.put("https://cache-spec.local/s404", new Response("not-found", { status: 404, headers: { "cache-control": "max-age=60" } }));
      out.directives = {
        noStore: !!(await cache.match("https://cache-spec.local/ns")),
        noCache: !!(await cache.match("https://cache-spec.local/nc")),
        priv: !!(await cache.match("https://cache-spec.local/priv")),
        bare: !!(await cache.match("https://cache-spec.local/bare")),
        sMaxAge: !!(await cache.match("https://cache-spec.local/sm")),
        expFut: !!(await cache.match("https://cache-spec.local/exp-fut")),
        expPast: !!(await cache.match("https://cache-spec.local/exp-past")),
        status404: (await cache.match("https://cache-spec.local/s404"))?.status ?? null
      };

      // 5. Set-Cookie: blocked by default, stripped + cached with private=set-cookie
      await cache.put("https://cache-spec.local/sc-block", new Response("sc", { headers: { "cache-control": "public, max-age=60", "set-cookie": "a=1" } }));
      await cache.put("https://cache-spec.local/sc-strip", new Response("sc-ok", { headers: { "cache-control": "public, max-age=60, private=set-cookie", "set-cookie": "a=1" } }));
      const scStrip = await cache.match("https://cache-spec.local/sc-strip");
      out.setCookie = {
        blocked: !!(await cache.match("https://cache-spec.local/sc-block")),
        strippedBody: scStrip ? await scStrip.text() : null,
        strippedHeader: scStrip ? scStrip.headers.get("set-cookie") : "missing"
      };

      // 6. Conditional requests: If-None-Match (exact, weak, list, *) & If-Modified-Since
      const lm = new Date(Date.now() - 30000).toUTCString();
      await cache.put("https://cache-spec.local/cond", new Response("cond-body", {
        headers: { "cache-control": "max-age=60", etag: '"v42"', "last-modified": lm }
      }));
      const cExact = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-none-match": '"v42"' } }));
      const cWeak = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-none-match": 'W/"v42"' } }));
      const cList = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-none-match": '"other", "v42"' } }));
      const cMiss = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-none-match": '"nope"' } }));
      const cImsHit = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-modified-since": new Date().toUTCString() } }));
      const cImsMiss = await cache.match(new Request("https://cache-spec.local/cond", { headers: { "if-modified-since": new Date(Date.now() - 120000).toUTCString() } }));
      out.conditional = {
        exact: cExact ? { status: cExact.status, len: (await cExact.text()).length, cf: cExact.headers.get("cf-cache-status") } : null,
        weak: cWeak?.status ?? null,
        list: cList?.status ?? null,
        missStatus: cMiss?.status ?? null,
        imsHit: cImsHit?.status ?? null,
        imsMiss: cImsMiss?.status ?? null
      };

      // 7. Vary multi-variant matching + targeted delete
      const vUrl = "https://cache-spec.local/vary-item";
      await cache.put(new Request(vUrl, { headers: { "accept-language": "en", "accept-encoding": "gzip" } }), new Response("EN-GZIP", { headers: { vary: "Accept-Language, Accept-Encoding", "cache-control": "max-age=60" } }));
      await cache.put(new Request(vUrl, { headers: { "accept-language": "fr", "accept-encoding": "gzip" } }), new Response("FR-GZIP", { headers: { vary: "Accept-Language, Accept-Encoding", "cache-control": "max-age=60" } }));
      const vEn = await cache.match(new Request(vUrl, { headers: { "accept-language": "en", "accept-encoding": "gzip" } }));
      const vFr = await cache.match(new Request(vUrl, { headers: { "accept-language": "fr", "accept-encoding": "gzip" } }));
      const vDe = await cache.match(new Request(vUrl, { headers: { "accept-language": "de", "accept-encoding": "gzip" } }));
      const delEn = await cache.delete(new Request(vUrl, { headers: { "accept-language": "en", "accept-encoding": "gzip" } }));
      const vEnAfter = await cache.match(new Request(vUrl, { headers: { "accept-language": "en", "accept-encoding": "gzip" } }));
      const vFrAfter = await cache.match(new Request(vUrl, { headers: { "accept-language": "fr", "accept-encoding": "gzip" } }));
      out.vary = {
        en: vEn ? await vEn.text() : null,
        fr: vFr ? await vFr.text() : null,
        de: vDe ? await vDe.text() : null,
        delEn,
        enAfter: vEnAfter ? await vEnAfter.text() : null,
        frAfter: vFrAfter ? await vFrAfter.text() : null
      };

      // 8. caches.open() namespace isolation + delete(req, { ignoreMethod })
      const cA = await caches.open("ns-alpha");
      const cB = await caches.open("ns-beta");
      await cA.put(u1, new Response("alpha-val", { headers: { "cache-control": "max-age=60" } }));
      await cB.put(u1, new Response("beta-val", { headers: { "cache-control": "max-age=60" } }));
      const dPostFalse = await cA.delete(new Request(u1, { method: "POST" }));
      const dPostTrue = await cA.delete(new Request(u1, { method: "POST" }), { ignoreMethod: true });
      const dAgain = await cA.delete(u1);
      out.namespaces = {
        defVal: await (await cache.match(u1)).text(),
        betaVal: await (await cB.match(u1)).text(),
        dPostFalse,
        dPostTrue,
        dAgain,
        hasBeta: await caches.has("ns-beta"),
        deletedBeta: await caches.delete("ns-beta"),
        betaAfterDelete: !!(await (await caches.open("ns-beta")).match(u1))
      };

      return Response.json(out);
    }

    // 9. TTL expiry + Age increment + stale-while-revalidate endpoint
    if (url.pathname === "/spec/ttl-put") {
      await cache.put("https://cache-spec.local/ttl-short", new Response("short-lived", {
        headers: { "cache-control": "public, max-age=1" }
      }));
      await cache.put("https://cache-spec.local/ttl-swr", new Response("swr-body", {
        headers: { "cache-control": "public, max-age=1, stale-while-revalidate=30" }
      }));
      return Response.json({ ok: true });
    }
    if (url.pathname === "/spec/ttl-check") {
      const mShort = await cache.match("https://cache-spec.local/ttl-short");
      const mSwr = await cache.match("https://cache-spec.local/ttl-swr");
      return Response.json({
        shortPresent: !!mShort,
        swr: mSwr ? { body: await mSwr.text(), cf: mSwr.headers.get("cf-cache-status"), age: Number(mSwr.headers.get("age")) } : null
      });
    }

    // Benchmark endpoints (identical code on Beamflare & workerd!)
    if (url.pathname === "/bench/seed") {
      const body = JSON.stringify({ ok: true, items: Array.from({ length: 20 }, (_, i) => ({ id: i, name: "item-" + i })) });
      await cache.put("https://cache-bench.local/hot", new Response(body, {
        headers: { "content-type": "application/json", "cache-control": "public, max-age=300", etag: '"hot-v1"' }
      }));
      return Response.json({ seeded: true });
    }
    if (url.pathname === "/bench/hit") {
      const cached = await cache.match("https://cache-bench.local/hot");
      if (!cached) return new Response("miss", { status: 404, headers: { "cache-control": "no-store" } });
      return new Response(cached.body, {
        status: cached.status,
        headers: {
          "content-type": cached.headers.get("content-type") || "application/json",
          "x-cf-cache": cached.headers.get("cf-cache-status") || "",
          "cache-control": "no-store"
        }
      });
    }
    if (url.pathname === "/bench/cond304") {
      const cached = await cache.match(new Request("https://cache-bench.local/hot", { headers: { "if-none-match": '"hot-v1"' } }));
      if (!cached) return new Response("miss", { status: 404, headers: { "cache-control": "no-store" } });
      return new Response(null, { status: cached.status, headers: { "cache-control": "no-store" } });
    }
    if (url.pathname === "/bench/put-match") {
      const k = "https://cache-bench.local/dyn/" + (url.searchParams.get("k") || "0");
      await cache.put(k, new Response('{"k":"' + k + '"}', {
        headers: { "content-type": "application/json", "cache-control": "public, max-age=60" }
      }));
      const hit = await cache.match(k);
      if (!hit) return new Response("miss", { status: 500, headers: { "cache-control": "no-store" } });
      return new Response(hit.body, {
        status: hit.status,
        headers: { "content-type": "application/json", "cache-control": "no-store" }
      });
    }

    return new Response("Not Found", { status: 404 });
  }
};
`

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-cache-e2e-"))
  const workerDir = path.join(rootDir, "worker")
  fs.mkdirSync(workerDir, { recursive: true })
  fs.writeFileSync(
    path.join(workerDir, "wrangler.toml"),
    `name = "cache-api-e2e"\nmain = "worker.js"\ncompatibility_date = "2026-05-26"\n`
  )
  fs.writeFileSync(path.join(workerDir, "worker.js"), WORKER_SRC)

  let bfProc = null
  let wdProc = null
  const cleanup = () => {
    for (const p of [bfProc, wdProc]) {
      if (!p) continue
      try { process.kill(-p.pid, "SIGKILL") } catch {}
      try { p.kill("SIGKILL") } catch {}
    }
    try { fs.rmSync(rootDir, { recursive: true, force: true }) } catch {}
  }
  process.on("SIGINT", () => { cleanup(); process.exit(130) })

  try {
    console.log("\n======================================================================")
    console.log("  Beamflare Cloudflare Cache API E2E (Spec Conformance + Metrics)")
    console.log("======================================================================\n")

    console.log("1. Booting Beamflare node...")
    bfProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfcache_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SUNBEAM_RUNTIME_DIR,
          TSBEAM_RUNTIME_DIR: SUNBEAM_RUNTIME_DIR,
          PORT: String(BF_PORT),
          HOST: "127.0.0.1",
          DATA_DIR: path.join(rootDir, "bf-data"),
          STORAGE_ENGINE: "sqlite",
          BEAMFLARE_API_TOKEN: API_TOKEN
        },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      }
    )
    await waitForHttp(BF_PORT, "/__beamflare/status")
    console.log("   PASS  Beamflare ready")

    console.log("2. Deploying cache-api-e2e Worker via `wrangler deploy`...")
    const dep = spawnSync(WRANGLER_BIN, ["deploy"], {
      cwd: workerDir,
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
    assert.equal(dep.status, 0, `wrangler deploy failed: ${dep.stderr || dep.stdout}`)
    console.log("   PASS  Deployed cache-api-e2e\n")

    console.log("3. Running full Cloudflare Cache API spec conformance checks...")
    const specRes = await reqHttp(BF_PORT, "/spec/all")
    assert.equal(specRes.status, 200, `spec failed: ${specRes.body}`)
    const s = JSON.parse(specRes.body)

    // 1. Key equivalence + CF-Cache-Status + Age
    assert.equal(s.keyEquiv.str.body, "payload-v1")
    assert.equal(s.keyEquiv.str.cf, "HIT")
    assert.equal(s.keyEquiv.str.age, "0")
    assert.equal(s.keyEquiv.url, "payload-v1")
    assert.equal(s.keyEquiv.req, "payload-v1")
    console.log("   PASS  string/URL/Request key equivalence + CF-Cache-Status: HIT + Age: 0")

    // 2. Method handling
    assert.equal(s.putPostErr, "TypeError")
    assert.equal(s.methodHandling.postMiss, true)
    assert.equal(s.methodHandling.postHitBody, "payload-v1")
    assert.equal(s.methodHandling.headHitStatus, 200)
    assert.equal(s.methodHandling.headHitBodyLen, 0)
    console.log("   PASS  non-GET put() TypeError + ignoreMethod + HEAD empty body")

    // 3. 206, Vary: *, bodyUsed
    assert.equal(s.put206Err, "TypeError")
    assert.equal(s.putVaryStarErr, "TypeError")
    assert.equal(s.putBodyUsedErr, "TypeError")
    console.log("   PASS  206 Partial Content, Vary: *, and bodyUsed TypeErrors")

    // 4. Directives & Expires & 404
    assert.equal(s.directives.noStore, false)
    assert.equal(s.directives.noCache, false)
    assert.equal(s.directives.priv, false)
    assert.equal(s.directives.bare, false)
    assert.equal(s.directives.sMaxAge, true)
    assert.equal(s.directives.expFut, true)
    assert.equal(s.directives.expPast, false)
    assert.equal(s.directives.status404, 404)
    console.log("   PASS  Cache-Control (no-store/no-cache/private/s-maxage) + Expires + 404 caching")

    // 5. Set-Cookie
    assert.equal(s.setCookie.blocked, false)
    assert.equal(s.setCookie.strippedBody, "sc-ok")
    assert.equal(s.setCookie.strippedHeader, null)
    console.log("   PASS  Set-Cookie blocked by default; private=set-cookie strips & caches")

    // 6. Conditional 304 (If-None-Match + If-Modified-Since)
    assert.equal(s.conditional.exact.status, 304)
    assert.equal(s.conditional.exact.len, 0)
    assert.equal(s.conditional.exact.cf, "HIT")
    assert.equal(s.conditional.weak, 304)
    assert.equal(s.conditional.list, 304)
    assert.equal(s.conditional.missStatus, 200)
    assert.equal(s.conditional.imsHit, 304)
    assert.equal(s.conditional.imsMiss, 200)
    console.log("   PASS  Conditional 304 Not Modified (If-None-Match exact/weak/list + If-Modified-Since)")

    // 7. Vary multi-variant matching + targeted delete
    assert.equal(s.vary.en, "EN-GZIP")
    assert.equal(s.vary.fr, "FR-GZIP")
    assert.equal(s.vary.de, null)
    assert.equal(s.vary.delEn, true)
    assert.equal(s.vary.enAfter, null)
    assert.equal(s.vary.frAfter, "FR-GZIP")
    console.log("   PASS  Vary multi-variant matching (Accept-Language + Accept-Encoding) & targeted delete")

    // 8. Named caches isolation + delete(ignoreMethod) + CacheStorage.delete()
    assert.equal(s.namespaces.defVal, "payload-v1")
    assert.equal(s.namespaces.betaVal, "beta-val")
    assert.equal(s.namespaces.dPostFalse, false)
    assert.equal(s.namespaces.dPostTrue, true)
    assert.equal(s.namespaces.dAgain, false)
    assert.equal(s.namespaces.hasBeta, true)
    assert.equal(s.namespaces.deletedBeta, true)
    assert.equal(s.namespaces.betaAfterDelete, false)
    console.log("   PASS  caches.open() namespace isolation + CacheStorage has/delete + ignoreMethod delete")

    // 9. TTL expiry + Age increment + stale-while-revalidate
    assert.equal((await reqHttp(BF_PORT, "/spec/ttl-put")).status, 200)
    await sleep(1150)
    const ttl = JSON.parse((await reqHttp(BF_PORT, "/spec/ttl-check")).body)
    assert.equal(ttl.shortPresent, false, "max-age=1 entry must expire after 1.15s")
    assert.equal(ttl.swr.body, "swr-body")
    assert.equal(ttl.swr.cf, "STALE")
    assert.ok(ttl.swr.age >= 1, `Expected Age >= 1, got ${ttl.swr.age}`)
    console.log(`   PASS  TTL expiry + stale-while-revalidate (CF-Cache-Status: STALE, Age: ${ttl.swr.age})`)

    // 10. Status + Prometheus metrics exposition
    const statusJson = JSON.parse((await reqHttp(BF_PORT, "/__beamflare/status")).body)
    assert.ok(statusJson.cache && statusJson.cache.hits > 0 && statusJson.cache.entries > 0)
    const prom = (await reqHttp(BF_PORT, "/metrics")).body
    assert.ok(prom.includes("beamflare_cache_hits_total"))
    assert.ok(prom.includes("beamflare_cache_entries"))
    console.log(`   PASS  Status & Prometheus /metrics exposed (entries=${statusJson.cache.entries}, hits=${statusJson.cache.hits}, bytes=${statusJson.cache.bytes})\n`)

    if (RUN_BENCH) {
      console.log("======================================================================")
      console.log("  Head-to-Head Benchmark: Beamflare (OTP 29) vs workerd (C++/V8)")
      console.log("  Workload: Cloudflare Workers Cache API (caches.default)")
      console.log("======================================================================")

      wdProc = spawn(WRANGLER_BIN, ["dev", "--local", "--port", String(WD_PORT), "--inspector-port", "0"], {
        cwd: workerDir,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      })
      await waitForHttp(WD_PORT, "/health")
      await reqHttp(BF_PORT, "/bench/seed")
      await reqHttp(WD_PORT, "/bench/seed")

      const show = (label, bf, wd) => {
        const ratio = (bf.rps / wd.rps).toFixed(2) + "x"
        console.log(`\n  [${label}]`)
        console.log(`    beamflare : ${bf.ok}/${bf.total} OK | ${bf.rps.toFixed(1).padStart(8)} req/s | p50=${bf.p50.toFixed(2)}ms  p95=${bf.p95.toFixed(2)}ms`)
        console.log(`    workerd   : ${wd.ok}/${wd.total} OK | ${wd.rps.toFixed(1).padStart(8)} req/s | p50=${wd.p50.toFixed(2)}ms  p95=${wd.p95.toFixed(2)}ms  --> ${ratio} (${bf.rps >= wd.rps ? "WIN" : "GAP"})`)
      }

      const bfHit = await benchHttp(BF_PORT, 1000, 20, () => ({ path: "/bench/hit" }))
      const wdHit = await benchHttp(WD_PORT, 1000, 20, () => ({ path: "/bench/hit" }))
      show("Cache API: caches.default.match() HIT (c=20)", bfHit, wdHit)

      const bf304 = await benchHttp(BF_PORT, 500, 20, () => ({ path: "/bench/cond304" }))
      const wd304 = await benchHttp(WD_PORT, 500, 20, () => ({ path: "/bench/cond304" }))
      show("Cache API: conditional If-None-Match 304 (c=20)", bf304, wd304)

      const bfPm = await benchHttp(BF_PORT, 500, 15, (i) => ({ path: `/bench/put-match?k=${Math.abs(i) % 50}` }))
      const wdPm = await benchHttp(WD_PORT, 500, 15, (i) => ({ path: `/bench/put-match?k=${Math.abs(i) % 50}` }))
      show("Cache API: put() + match() roundtrip (c=15)", bfPm, wdPm)
      console.log("")
    }

    console.log("======================================================================")
    console.log("  ALL CLOUDFLARE CACHE API SPEC CONFORMANCE CHECKS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nCACHE API E2E FAILED:", err)
  process.exit(1)
})
