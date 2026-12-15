/**
 * Cloudflare Workers `HTMLRewriter` + `request.cf` (`IncomingRequestCfProperties`)
 * Full Spec Conformance E2E + Head-to-Head Benchmark vs `workerd` (C++/V8)
 *
 * Usage:
 *   npm run test:html-rewriter    # Full spec conformance E2E via real `wrangler deploy`
 *   npm run bench:html-rewriter   # Spec conformance + head-to-head Beamflare vs workerd benchmark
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

const BF_PORT = 18961
const WD_PORT = 18962
const COOKIE = "bf_htmlrewriter_e2e_cookie"
const API_TOKEN = "bf-htmlrewriter-e2e-token"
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
  await Promise.all(
    Array.from({ length: Math.min(conc, 16) }, (_, i) => {
      const opts = reqFactory(-1 - i)
      return reqHttp(port, opts.path, opts)
    })
  )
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
        if (r.status >= 200 && r.status < 300) ok++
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

const WORKER_SRC = `// Build a realistic ~4 KB HTML page for head-to-head benchmarks
const BENCH_CARDS = Array.from({ length: 10 }, (_, i) =>
  '<article class="card" data-idx="' + i + '">' +
  '<!-- card-comment-' + i + ' -->' +
  '<h3><a class="card-link" href="/articles/post-' + i + '">Edge Compute Article #' + i + '</a></h3>' +
  '<p class="summary">Streaming HTML transformation at the edge with zero origin latency and full CSS selector matching for post #' + i + '.</p>' +
  '<img src="/images/thumb-' + i + '.jpg" alt="Thumb ' + i + '">' +
  '</article>'
).join("\\n");

const BENCH_HTML =
  '<!DOCTYPE html>\\n' +
  '<html lang="en">\\n<head>\\n' +
  '<meta charset="utf-8">\\n' +
  '<meta name="description" content="Original description">\\n' +
  '<meta property="og:title" content="Original OG Title">\\n' +
  '<title>Original Page Title</title>\\n' +
  '<link rel="stylesheet" href="/assets/app.css">\\n' +
  '<style>.card > h3 { color: #111; } /* keep > intact */</style>\\n' +
  '</head>\\n<body>\\n' +
  '<!-- top-banner-comment -->\\n' +
  '<header><nav class="top-nav"><ul>' +
  '<li><a href="/home">Home</a></li>' +
  '<li><a href="/docs">Docs</a></li>' +
  '<li><a href="/pricing">Pricing</a></li>' +
  '<li><a href="https://external.example.com/blog">Blog</a></li>' +
  '</ul></nav></header>\\n' +
  '<main id="content">\\n' + BENCH_CARDS + '\\n</main>\\n' +
  '<script>if (1 < 2 && 3 > 1) { window.__ok = "<div>safe</div>"; }</script>\\n' +
  '<footer><span>Copyright 2026</span></footer>\\n' +
  '</body>\\n</html>';

export default {
  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      return Response.json({ ok: true, benchHtmlBytes: BENCH_HTML.length });
    }

    // -----------------------------------------------------------------------
    // Spec 1: CSS Selectors (tag, #id, .class, all attr ops, compound, comma,
    //         descendant, direct child, :first-child, :nth-child, :not, :root)
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/selectors") {
      const html = [
        '<html lang="en-US">',
        '<body>',
        '<h1 class="title">Main</h1>',
        '<h2 class="subtitle">Sub</h2>',
        '<div id="hero" class="box featured" data-tags="alpha beta gamma" data-lang="en-US" data-env="PROD">',
        '  <p class="lead">First para</p>',
        '  <section><p>Nested para</p></section>',
        '  <a id="cta" class="btn primary" href="https://beamflare.dev/docs.pdf">Download</a>',
        '  <a class="btn secondary" href="/local/page">Local</a>',
        '</div>',
        '<ul class="items">',
        '  <li class="a">One</li>',
        '  <li class="b">Two</li>',
        '  <li class="c">Three</li>',
        '  <li class="d">Four</li>',
        '</ul>',
        '</body>',
        '</html>'
      ].join("");

      const hits = {
        commaCount: 0,
        descendantP: [],
        directLi: [],
        firstChildLi: [],
        nthEvenLi: [],
        notActiveLi: [],
        attrOps: [],
        compoundCta: 0,
        rootTag: null
      };

      const res = new HTMLRewriter()
        .on(":root", { element(el) { hits.rootTag = el.tagName; } })
        .on("h1, h2, .subtitle", {
          element(el) {
            hits.commaCount++;
            el.setAttribute("data-heading", "1");
          }
        })
        .on("div p", {
          element(el) {
            hits.descendantP.push(el.getAttribute("class") || "none");
          }
        })
        .on("ul > li", {
          element(el) {
            hits.directLi.push(el.getAttribute("class"));
          }
        })
        .on("ul > li:first-child", {
          element(el) {
            hits.firstChildLi.push(el.getAttribute("class"));
          }
        })
        .on("ul > li:nth-child(2n)", {
          element(el) {
            hits.nthEvenLi.push(el.getAttribute("class"));
          }
        })
        .on("ul > li:not(.b, .d)", {
          element(el) {
            hits.notActiveLi.push(el.getAttribute("class"));
          }
        })
        .on('[data-tags]', { element() { hits.attrOps.push("exists"); } })
        .on('[data-tags~="beta"]', { element() { hits.attrOps.push("~="); } })
        .on('[data-lang|="en"]', { element() { hits.attrOps.push("|="); } })
        .on('[href^="https://"]', { element() { hits.attrOps.push("^="); } })
        .on('[href$=".pdf"]', { element() { hits.attrOps.push("$="); } })
        .on('[href*="beamflare"]', { element() { hits.attrOps.push("*="); } })
        .on('[data-env="prod" i]', { element() { hits.attrOps.push("=i"); } })
        .on('a.btn.primary#cta[href^="https"]', {
          element(el) {
            hits.compoundCta++;
            el.setAttribute("rel", "noopener");
          }
        })
        .transform(new Response(html, { headers: { "content-type": "text/html" } }));

      const outHtml = await res.text();
      return Response.json({ hits, outHtml });
    }

    // -----------------------------------------------------------------------
    // Spec 2: Element mutations, attributes, tagName rename, onEndTag
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/mutations") {
      const attrLog = {};
      const r1 = new HTMLRewriter()
        .on("div#main", {
          element(el) {
            attrLog.initialTag = el.tagName;
            attrLog.initialAttrs = [...el.attributes];
            attrLog.hasX = el.hasAttribute("DATA-X");
            attrLog.getX = el.getAttribute("data-x");
            attrLog.getMissing = el.getAttribute("missing");
            attrLog.hasBool = el.hasAttribute("disabled");
            attrLog.getBool = el.getAttribute("disabled");
            attrLog.ns = el.namespaceURI;
            el.tagName = "section";
            el.setAttribute("data-y", 'a"b');
            el.removeAttribute("data-x");
            attrLog.afterTag = el.tagName;
            attrLog.afterAttrs = [...el.attributes];
          }
        })
        .transform(new Response('<DIV id="main" data-x="1" disabled>body</DIV>'));

      const rOrder = new HTMLRewriter()
        .on("p", {
          element(el) {
            el.before("<b>B1</b>");
            el.before("<i>B2</i>", { html: true });
            el.prepend("<span>P1</span>");
            el.prepend("<em>P2</em>", { html: true });
            el.append("<span>A1</span>");
            el.append("<em>A2</em>", { html: true });
            el.after("<b>AF1</b>");
            el.after("<i>AF2</i>", { html: true });
          }
        })
        .transform(new Response("<div><p>MID</p></div>"));

      const rOps = new HTMLRewriter()
        .on("a", { element(el) { el.setInnerContent("<b>NEW</b>"); } })
        .on("b", { element(el) { el.setInnerContent("<i>HTML</i>", { html: true }); } })
        .on("c", { element(el) { el.replace("<span>REP</span>"); } })
        .on("d", { element(el) { el.replace("<span>RHTML</span>", { html: true }); } })
        .on("e", { element(el) { el.before("[BE]"); el.after("[AE]"); el.remove(); } })
        .on("f", { element(el) { el.removeAndKeepContent(); } })
        .on("y", { element(el) { el.prepend("P0"); el.setInnerContent("IN"); el.append("A1"); } })
        .on("z", { element(el) { el.setInnerContent("IN1"); el.prepend("P2"); el.append("A2"); } })
        .transform(new Response("<a>old</a><b>old</b><c>old</c><d>old</d><e>gone</e><f>kept<b>sub</b></f><y>x</y><z>x</z>"));

      const endLog = [];
      const rEnd = new HTMLRewriter()
        .on("div.a", {
          element(el) {
            el.onEndTag((endTag) => {
              endLog.push(endTag.name);
              endTag.before("[EB]");
              endTag.after("[EA]");
            });
          }
        })
        .on("div.b", {
          element(el) {
            el.onEndTag((endTag) => {
              endTag.name = "span";
            });
          }
        })
        .on("div.c", {
          element(el) {
            el.onEndTag((endTag) => {
              endTag.before("[B]");
              endTag.after("[A]");
              endTag.remove();
            });
          }
        })
        .on("div.d", {
          element(el) {
            el.append("[APP]");
            el.after("[EL_AFTER]");
            el.onEndTag((endTag) => {
              endTag.before("[END_BEFORE]");
              endTag.after("[END_AFTER]");
            });
          }
        })
        .transform(new Response('<div class="a">1</div><div class="b">2</div><div class="c">3</div><div class="d">4</div>'));

      return Response.json({
        attrLog,
        attrHtml: await r1.text(),
        orderHtml: await rOrder.text(),
        opsHtml: await rOps.text(),
        endLog,
        endHtml: await rEnd.text()
      });
    }

    // -----------------------------------------------------------------------
    // Spec 3: comments(), text() (lastInTextNode coalescing), onDocument()
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/comments-text-doc") {
      let buf = "";
      const commentSeen = [];
      const r1 = new HTMLRewriter()
        .on("div", {
          comments(c) {
            commentSeen.push(c.text);
            c.text = "updated";
            c.before("[CB]");
            c.after("[CA]");
          },
          text(t) {
            buf += t.text;
            if (t.lastInTextNode) {
              t.replace(buf.toUpperCase());
              buf = "";
            } else {
              t.remove();
            }
          }
        })
        .transform(new Response("<div>hello<!-- old -->world</div>"));

      const docLog = { doctype: null, commentsRemoved: 0 };
      const rDoc = new HTMLRewriter()
        .onDocument({
          doctype(d) {
            docLog.doctype = { name: d.name, publicId: d.publicId, systemId: d.systemId };
          },
          comments(c) {
            docLog.commentsRemoved++;
            c.remove();
          },
          end(end) {
            end.append("<!-- injected-footer -->", { html: true });
            end.append("<escaped>");
          }
        })
        .transform(new Response('<!DOCTYPE html PUBLIC "-//W3C//DTD HTML 4.01//EN" "http://www.w3.org/TR/html4/strict.dtd"><!-- secret --><p>hi</p>'));

      return Response.json({
        commentSeen,
        r1Html: await r1.text(),
        docLog,
        rDocHtml: await rDoc.text()
      });
    }

    // -----------------------------------------------------------------------
    // Spec 4: Async element handler (Promise.resolve + caches.default.match!)
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/async") {
      const cacheKey = "https://htmlrewriter-spec.local/banner";
      await caches.default.put(
        cacheKey,
        new Response("CACHED-BANNER-V1", {
          headers: { "content-type": "text/plain", "cache-control": "public, max-age=60" }
        })
      );

      const res = new HTMLRewriter()
        .on("#async-slot", {
          async element(el) {
            await Promise.resolve();
            const cached = await caches.default.match(cacheKey);
            const banner = cached ? await cached.text() : "MISS";
            el.setInnerContent(banner);
            el.setAttribute("data-hydrated", "true");
          }
        })
        .transform(new Response('<div id="async-slot">loading...</div>'));

      return Response.json({ html: await res.text() });
    }

    // -----------------------------------------------------------------------
    // Spec 5: <script>/<style> raw text preservation + void elements + SVG
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/raw-and-void") {
      const seen = [];
      const namespaces = {};
      const input =
        '<div>' +
        '<img src="a.png"><br><meta charset="utf-8"><input type="text">' +
        '<svg><path d="M0 0" /><circle r="5"/></svg>' +
        '<script>if (a < b && c > d) return "<div>fake</div>";</script>' +
        '<style>.a > .b { content: "<span>nope</span>"; }</style>' +
        '</div>';

      const res = new HTMLRewriter()
        .on("*", {
          element(el) {
            seen.push(el.tagName);
            namespaces[el.tagName] = el.namespaceURI;
          }
        })
        .on("img", {
          element(el) {
            el.setAttribute("loading", "lazy");
            el.before("[BI]");
            el.after("[AI]");
            el.prepend("[NOOP]");
            el.append("[NOOP]");
          }
        })
        .on("script", {
          element(el) {
            el.setAttribute("nonce", "xyz");
          }
        })
        .transform(new Response(input));

      return Response.json({ html: await res.text(), seen, namespaces });
    }

    // -----------------------------------------------------------------------
    // Spec 6: Split-chunk streaming ReadableStream (split every 7 bytes!)
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/streaming") {
      const fullHtml =
        '<!DOCTYPE html><div class="stream-box" data-role="hero">' +
        '<!-- strip-me -->' +
        '<a href="/docs">hello streaming world</a>' +
        '<script>if (x < y && y > z) { const s = "</scr" + "ipt><span>"; }</script>' +
        '</div>';

      const encoded = new TextEncoder().encode(fullHtml);
      const chunkedStream = new ReadableStream({
        start(controller) {
          for (let i = 0; i < encoded.length; i += 7) {
            controller.enqueue(encoded.slice(i, Math.min(i + 7, encoded.length)));
          }
          controller.close();
        }
      });

      const origRes = new Response(chunkedStream, {
        status: 201,
        statusText: "Created",
        headers: {
          "content-type": "text/html; charset=utf-8",
          "content-length": String(encoded.length),
          "x-preserved": "yes",
          "set-cookie": "sid=abc; Path=/"
        }
      });

      let textBuf = "";
      let textChunksSeen = 0;
      const transformed = new HTMLRewriter()
        .on("div.stream-box", {
          element(el) {
            el.setAttribute("data-streamed", "ok");
          },
          comments(c) {
            c.remove();
          }
        })
        .on("a[href^='/docs']", {
          element(el) {
            el.setAttribute("href", "https://cdn.example.com" + el.getAttribute("href"));
          },
          text(t) {
            textChunksSeen++;
            textBuf += t.text;
            if (t.lastInTextNode) {
              t.replace(textBuf.toUpperCase());
              textBuf = "";
            } else {
              t.remove();
            }
          }
        })
        .on("script", {
          element(el) {
            el.setAttribute("data-safe", "1");
          }
        })
        .onDocument({
          end(end) {
            end.append("<!-- eof -->", { html: true });
          }
        })
        .transform(origRes);

      const outHtml = await transformed.text();
      return Response.json({
        status: transformed.status,
        statusText: transformed.statusText,
        contentLength: transformed.headers.get("content-length"),
        contentType: transformed.headers.get("content-type"),
        xPreserved: transformed.headers.get("x-preserved"),
        setCookie: transformed.headers.get("set-cookie"),
        textChunksSeen,
        html: outHtml
      });
    }

    // -----------------------------------------------------------------------
    // Spec 7: request.cf (IncomingRequestCfProperties)
    // -----------------------------------------------------------------------
    if (url.pathname === "/spec/cf") {
      return Response.json({
        hasCf: request.cf !== undefined && request.cf !== null,
        cf: request.cf
      });
    }

    // -----------------------------------------------------------------------
    // Benchmark 1: Attribute & link rewriting + analytics <script> injection
    //              (~4 KB HTML page, Cache-Control: no-store)
    // -----------------------------------------------------------------------
    if (url.pathname === "/bench/links-script") {
      const originRes = new Response(BENCH_HTML, {
        headers: {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "no-store"
        }
      });
      return new HTMLRewriter()
        .on('a[href^="/"]', {
          element(el) {
            const href = el.getAttribute("href");
            if (href) el.setAttribute("href", "https://cdn.beamflare.dev" + href);
          }
        })
        .on("img", {
          element(el) {
            el.setAttribute("loading", "lazy");
            el.setAttribute("decoding", "async");
          }
        })
        .on("head", {
          element(el) {
            el.append('<script defer src="https://analytics.beamflare.dev/beacon.js"></script>', { html: true });
          }
        })
        .transform(originRes);
    }

    // -----------------------------------------------------------------------
    // Benchmark 2: Multi-selector DOM rewrite (title, meta tags, nav links,
    //              comment stripping, footer injection, Cache-Control: no-store)
    // -----------------------------------------------------------------------
    if (url.pathname === "/bench/multi-dom") {
      const originRes = new Response(BENCH_HTML, {
        headers: {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "no-store"
        }
      });
      return new HTMLRewriter()
        .on("title", {
          element(el) {
            el.setInnerContent("Beamflare Edge — Live Rewritten");
          }
        })
        .on('meta[name="description"]', {
          element(el) {
            el.setAttribute("content", "Rewritten at the edge by Beamflare HTMLRewriter");
          }
        })
        .on('meta[property="og:title"]', {
          element(el) {
            el.setAttribute("content", "Beamflare Edge OG Title");
          }
        })
        .on("nav.top-nav > ul > li > a", {
          element(el) {
            el.setAttribute("data-nav", "tracked");
            const href = el.getAttribute("href");
            if (href && href.startsWith("https://")) {
              el.setAttribute("target", "_blank");
              el.setAttribute("rel", "noopener noreferrer");
            }
          }
        })
        .on("footer", {
          element(el) {
            el.append(' | <em>Served from ' + (request.cf?.colo || "EDGE") + '</em>', { html: true });
          }
        })
        .onDocument({
          comments(c) {
            c.remove();
          }
        })
        .transform(originRes);
    }

    return new Response("Not Found", { status: 404 });
  }
};
`

async function main() {
  const rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "beamflare-htmlrewriter-e2e-"))
  const workerDir = path.join(rootDir, "worker")
  fs.mkdirSync(workerDir, { recursive: true })
  fs.writeFileSync(
    path.join(workerDir, "wrangler.toml"),
    `name = "htmlrewriter-cf-e2e"\nmain = "worker.js"\ncompatibility_date = "2026-05-26"\n`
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
    console.log("  Beamflare HTMLRewriter + request.cf E2E (Spec Conformance)")
    console.log("======================================================================\n")

    console.log("1. Booting Beamflare node...")
    bfProc = spawn(
      process.env.SUNBEAM_BIN || "sunbeam",
      ["run", "--name", `bfhr_${crypto.randomBytes(3).toString("hex")}@127.0.0.1`, "--cookie", COOKIE, "src/server.ts"],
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

    console.log("2. Deploying htmlrewriter-cf-e2e Worker via `wrangler deploy`...")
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
    console.log("   PASS  Deployed htmlrewriter-cf-e2e\n")

    console.log("3. Running full HTMLRewriter + request.cf spec conformance checks...")

    // Spec 1: CSS Selectors
    const selRes = await reqHttp(BF_PORT, "/spec/selectors")
    assert.equal(selRes.status, 200, `selectors failed: ${selRes.body}`)
    const sel = JSON.parse(selRes.body)
    assert.equal(sel.hits.rootTag, "html")
    assert.equal(sel.hits.commaCount, 2, "h1 and h2.subtitle should each match once (deduplicated)")
    assert.deepEqual(sel.hits.descendantP, ["lead", "none"])
    assert.deepEqual(sel.hits.directLi, ["a", "b", "c", "d"])
    assert.deepEqual(sel.hits.firstChildLi, ["a"])
    assert.deepEqual(sel.hits.nthEvenLi, ["b", "d"])
    assert.deepEqual(sel.hits.notActiveLi, ["a", "c"])
    assert.deepEqual(sel.hits.attrOps, ["exists", "~=", "|=", "=i", "^=", "$=", "*="])
    assert.equal(sel.hits.compoundCta, 1)
    assert.ok(sel.outHtml.includes('rel="noopener"'))
    assert.ok(sel.outHtml.includes('<h1 class="title" data-heading="1">'))
    assert.ok(sel.outHtml.includes('<h2 class="subtitle" data-heading="1">'))
    console.log("   PASS  CSS selectors (tag/#id/.class/all attr ops/i-flag/compound/comma/descendant/child/:first-child/:nth-child/:not/:root)")

    // Spec 2: Element mutations + onEndTag
    const mutRes = await reqHttp(BF_PORT, "/spec/mutations")
    assert.equal(mutRes.status, 200, `mutations failed: ${mutRes.body}`)
    const mut = JSON.parse(mutRes.body)
    assert.equal(mut.attrLog.initialTag, "div")
    assert.equal(mut.attrLog.afterTag, "section")
    assert.equal(mut.attrLog.hasX, true)
    assert.equal(mut.attrLog.getX, "1")
    assert.equal(mut.attrLog.getMissing, null)
    assert.equal(mut.attrLog.hasBool, true)
    assert.equal(mut.attrLog.getBool, "")
    assert.equal(mut.attrLog.ns, "http://www.w3.org/1999/xhtml")
    assert.deepEqual(mut.attrLog.initialAttrs, [["id", "main"], ["data-x", "1"], ["disabled", ""]])
    assert.deepEqual(mut.attrLog.afterAttrs, [["id", "main"], ["disabled", ""], ["data-y", 'a"b']])
    assert.equal(mut.attrHtml, '<section id="main" disabled data-y="a&quot;b">body</section>')
    assert.equal(
      mut.orderHtml,
      "<div>&lt;b&gt;B1&lt;/b&gt;<i>B2</i><p><em>P2</em>&lt;span&gt;P1&lt;/span&gt;MID&lt;span&gt;A1&lt;/span&gt;<em>A2</em></p><i>AF2</i>&lt;b&gt;AF1&lt;/b&gt;</div>"
    )
    assert.equal(
      mut.opsHtml,
      "<a>&lt;b&gt;NEW&lt;/b&gt;</a><b><i>HTML</i></b>&lt;span&gt;REP&lt;/span&gt;<span>RHTML</span>[BE][AE]kept<b><i>HTML</i></b><y>INA1</y><z>P2IN1A2</z>"
    )
    assert.deepEqual(mut.endLog, ["div"])
    assert.equal(
      mut.endHtml,
      '<div class="a">1[EB]</div>[EA]<div class="b">2</span><div class="c">3[B][A]<div class="d">4[APP][END_BEFORE]</div>[END_AFTER][EL_AFTER]'
    )
    console.log("   PASS  Element mutations (tagName/attrs/before/after/prepend/append/setInnerContent/replace/remove/removeAndKeepContent/onEndTag)")

    // Spec 3: comments(), text(), onDocument()
    const ctdRes = await reqHttp(BF_PORT, "/spec/comments-text-doc")
    assert.equal(ctdRes.status, 200, `comments-text-doc failed: ${ctdRes.body}`)
    const ctd = JSON.parse(ctdRes.body)
    assert.deepEqual(ctd.commentSeen, [" old "])
    assert.equal(ctd.r1Html, "<div>HELLO[CB]<!--updated-->[CA]WORLD</div>")
    assert.deepEqual(ctd.docLog.doctype, {
      name: "html",
      publicId: "-//W3C//DTD HTML 4.01//EN",
      systemId: "http://www.w3.org/TR/html4/strict.dtd"
    })
    assert.equal(ctd.docLog.commentsRemoved, 1)
    assert.equal(
      ctd.rDocHtml,
      '<!DOCTYPE html PUBLIC "-//W3C//DTD HTML 4.01//EN" "http://www.w3.org/TR/html4/strict.dtd"><p>hi</p><!-- injected-footer -->&lt;escaped&gt;'
    )
    console.log("   PASS  comments(), text() (lastInTextNode), and onDocument({ doctype, comments, end })")

    // Spec 4: Async element handler (Promise + caches.default.match)
    const asyncRes = await reqHttp(BF_PORT, "/spec/async")
    assert.equal(asyncRes.status, 200, `async failed: ${asyncRes.body}`)
    const asyncData = JSON.parse(asyncRes.body)
    assert.equal(asyncData.html, '<div id="async-slot" data-hydrated="true">CACHED-BANNER-V1</div>')
    console.log("   PASS  async element handler (Promise.resolve + await caches.default.match())")

    // Spec 5: <script>/<style> raw text preservation + void elements + SVG
    const rawRes = await reqHttp(BF_PORT, "/spec/raw-and-void")
    assert.equal(rawRes.status, 200, `raw-and-void failed: ${rawRes.body}`)
    const raw = JSON.parse(rawRes.body)
    assert.deepEqual(raw.seen, ["div", "img", "br", "meta", "input", "svg", "path", "circle", "script", "style"])
    assert.equal(raw.namespaces.div, "http://www.w3.org/1999/xhtml")
    assert.equal(raw.namespaces.svg, "http://www.w3.org/2000/svg")
    assert.equal(raw.namespaces.path, "http://www.w3.org/2000/svg")
    assert.equal(
      raw.html,
      '<div>[BI]<img src="a.png" loading="lazy">[AI]<br><meta charset="utf-8"><input type="text">' +
        '<svg><path d="M0 0" /><circle r="5"/></svg>' +
        '<script nonce="xyz">if (a < b && c > d) return "<div>fake</div>";</script>' +
        '<style>.a > .b { content: "<span>nope</span>"; }</style></div>'
    )
    console.log("   PASS  <script>/<style> raw text preservation + void elements + SVG self-closing & namespaceURI")

    // Spec 6: Split-chunk streaming ReadableStream (every 7 bytes!) + Content-Length stripping
    const stRes = await reqHttp(BF_PORT, "/spec/streaming")
    assert.equal(stRes.status, 200, `streaming failed: ${stRes.body}`)
    const st = JSON.parse(stRes.body)
    assert.equal(st.status, 201)
    assert.equal(st.statusText, "Created")
    assert.equal(st.contentLength, null, "Content-Length MUST be stripped by HTMLRewriter.transform()")
    assert.equal(st.contentType, "text/html; charset=utf-8")
    assert.equal(st.xPreserved, "yes")
    assert.equal(st.setCookie, "sid=abc; Path=/")
    assert.ok(st.textChunksSeen >= 3, `Expected multiple streaming text chunks, got ${st.textChunksSeen}`)
    assert.equal(
      st.html,
      '<!DOCTYPE html><div class="stream-box" data-role="hero" data-streamed="ok">' +
        '<a href="https://cdn.example.com/docs">HELLO STREAMING WORLD</a>' +
        '<script data-safe="1">if (x < y && y > z) { const s = "</scr" + "ipt><span>"; }</script>' +
        '</div><!-- eof -->'
    )
    console.log(`   PASS  7-byte split-chunk streaming ReadableStream (${st.textChunksSeen} text chunks coalesced) + Content-Length stripped + headers/status preserved`)

    // Spec 7: request.cf (IncomingRequestCfProperties)
    const cfRes = await reqHttp(BF_PORT, "/spec/cf")
    assert.equal(cfRes.status, 200, `cf failed: ${cfRes.body}`)
    const cfData = JSON.parse(cfRes.body)
    assert.equal(cfData.hasCf, true)
    assert.equal(cfData.cf.colo, "SJC")
    assert.equal(cfData.cf.country, "US")
    assert.equal(cfData.cf.city, "San Jose")
    assert.equal(cfData.cf.region, "California")
    assert.equal(cfData.cf.regionCode, "CA")
    assert.equal(cfData.cf.continent, "NA")
    assert.equal(cfData.cf.timezone, "America/Los_Angeles")
    assert.equal(cfData.cf.asn, 13335)
    assert.equal(cfData.cf.asOrganization, "Beamflare")
    assert.equal(cfData.cf.httpProtocol, "HTTP/1.1")
    assert.equal(cfData.cf.tlsVersion, "TLSv1.3")
    assert.equal(typeof cfData.cf.tlsCipher, "string")
    assert.equal(typeof cfData.cf.clientTcpRtt, "number")
    assert.equal(typeof cfData.cf.edgeRequestKeepAliveStatus, "number")
    assert.equal(typeof cfData.cf.latitude, "string")
    assert.equal(typeof cfData.cf.longitude, "string")
    assert.equal(typeof cfData.cf.postalCode, "string")
    assert.deepEqual(cfData.cf.hostMetadata, {})
    assert.equal(cfData.cf.botManagement.score, 99)
    assert.equal(cfData.cf.botManagement.verifiedBot, false)
    assert.equal(cfData.cf.botManagement.corporateProxy, false)
    assert.equal(cfData.cf.botManagement.staticResource, false)
    console.log("   PASS  request.cf (IncomingRequestCfProperties: colo/geo/asn/httpProtocol/tls/botManagement)\n")

    // Sanity check both benchmark endpoints on Beamflare before benchmarking
    const b1Check = await reqHttp(BF_PORT, "/bench/links-script")
    assert.equal(b1Check.status, 200)
    assert.ok(b1Check.body.includes("https://cdn.beamflare.dev/articles/post-9"))
    assert.ok(b1Check.body.includes('loading="lazy"'))
    assert.ok(b1Check.body.includes("https://analytics.beamflare.dev/beacon.js"))
    assert.ok(b1Check.body.includes('if (1 < 2 && 3 > 1)'))

    const b2Check = await reqHttp(BF_PORT, "/bench/multi-dom")
    assert.equal(b2Check.status, 200)
    assert.ok(b2Check.body.includes("<title>Beamflare Edge — Live Rewritten</title>"))
    assert.ok(b2Check.body.includes('content="Rewritten at the edge by Beamflare HTMLRewriter"'))
    assert.ok(b2Check.body.includes('data-nav="tracked"'))
    assert.ok(b2Check.body.includes('target="_blank"'))
    assert.ok(b2Check.body.includes("Served from SJC"))
    assert.ok(!b2Check.body.includes("card-comment-0"))
    assert.ok(!b2Check.body.includes("top-banner-comment"))

    if (RUN_BENCH) {
      const health = JSON.parse((await reqHttp(BF_PORT, "/health")).body)
      console.log("======================================================================")
      console.log("  Head-to-Head Benchmark: Beamflare (OTP 29) vs workerd (C++/V8)")
      console.log(`  Workload: HTMLRewriter.transform() on ${health.benchHtmlBytes} B HTML (no-store)`)
      console.log("======================================================================")

      wdProc = spawn(WRANGLER_BIN, ["dev", "--local", "--port", String(WD_PORT), "--inspector-port", "0"], {
        cwd: workerDir,
        env: { ...process.env, WRANGLER_SEND_METRICS: "false" },
        stdio: ["ignore", "pipe", "pipe"],
        detached: true
      })
      await waitForHttp(WD_PORT, "/health")

      // Sanity check workerd produces same rewrites
      const wdB1Check = await reqHttp(WD_PORT, "/bench/links-script")
      assert.equal(wdB1Check.status, 200)
      assert.ok(wdB1Check.body.includes("https://cdn.beamflare.dev/articles/post-9"))
      assert.ok(wdB1Check.body.includes("https://analytics.beamflare.dev/beacon.js"))

      const wdB2Check = await reqHttp(WD_PORT, "/bench/multi-dom")
      assert.equal(wdB2Check.status, 200)
      assert.ok(wdB2Check.body.includes("<title>Beamflare Edge — Live Rewritten</title>"))
      assert.ok(!wdB2Check.body.includes("card-comment-0"))

      const show = (label, bf, wd) => {
        const ratio = (bf.rps / wd.rps).toFixed(2) + "x"
        console.log(`\n  [${label}]`)
        console.log(
          `    beamflare : ${bf.ok}/${bf.total} OK | ${bf.rps.toFixed(1).padStart(8)} req/s | p50=${bf.p50.toFixed(2)}ms  p95=${bf.p95.toFixed(2)}ms`
        )
        console.log(
          `    workerd   : ${wd.ok}/${wd.total} OK | ${wd.rps.toFixed(1).padStart(8)} req/s | p50=${wd.p50.toFixed(2)}ms  p95=${wd.p95.toFixed(2)}ms  --> ${ratio} (${bf.rps >= wd.rps ? "WIN" : "GAP"})`
        )
      }

      const bf1 = await benchHttp(BF_PORT, 500, 15, () => ({ path: "/bench/links-script" }))
      const wd1 = await benchHttp(WD_PORT, 500, 15, () => ({ path: "/bench/links-script" }))
      show("Benchmark 1: Attr & link rewrite + analytics <script> injection (~4 KB, c=15)", bf1, wd1)

      const bf2 = await benchHttp(BF_PORT, 500, 15, () => ({ path: "/bench/multi-dom" }))
      const wd2 = await benchHttp(WD_PORT, 500, 15, () => ({ path: "/bench/multi-dom" }))
      show("Benchmark 2: Multi-selector DOM rewrite + comment strip + footer (~4 KB, c=15)", bf2, wd2)
      console.log("")
    }

    console.log("======================================================================")
    console.log("  ALL HTMLREWRITER + REQUEST.CF SPEC CONFORMANCE CHECKS PASSED!")
    console.log("======================================================================\n")
  } finally {
    cleanup()
  }
}

main().catch((err) => {
  console.error("\nHTMLREWRITER + REQUEST.CF E2E FAILED:", err)
  process.exit(1)
})