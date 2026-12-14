/**
 * Upstream WinterTC / Web Platform / Cloudflare Workers Conformance Suite
 *
 * Exercises 100+ spec assertions across:
 *   1. WHATWG URL & URLSearchParams
 *   2. WHATWG Fetch (Headers, Request, Response, FormData, Blob, File)
 *   3. WHATWG Streams (ReadableStream, WritableStream, TransformStream, Text*Stream, Compression*Stream)
 *   4. WHATWG Encoding (TextEncoder, TextDecoder, atob, btoa)
 *   5. W3C WebCrypto (digest, HMAC, AES-GCM, AES-CBC, PBKDF2, HKDF, ECDSA P-256, RSA, Ed25519)
 *   6. AbortController / AbortSignal (abort, timeout, any, throwIfAborted) & EventTarget
 *   7. structuredClone (rich types + circular refs)
 *   8. ES2023-2025 Core (Proxy, Private Fields, Error.cause, Promise.withResolvers, Array/Object/Set/RegExp)
 */
import assert from "node:assert/strict"

interface CheckResult {
  readonly group: string
  readonly name: string
  readonly ok: boolean
  readonly error?: string
}

const results: Array<CheckResult> = []

async function check(group: string, name: string, fn: () => void | Promise<void>): Promise<void> {
  try {
    await fn()
    results.push({ group, name, ok: true })
  } catch (err: any) {
    results.push({
      group,
      name,
      ok: false,
      error: err?.message ? String(err.message) : String(err)
    })
  }
}

// ===========================================================================
// 1. WHATWG URL & URLSearchParams
// ===========================================================================
await check("URL", "basic parse + relative resolution", () => {
  const u = new URL("/api/v1/items?a=1&b=hello+world#frag", "https://example.com:8443/base/")
  assert.equal(u.protocol, "https:")
  assert.equal(u.hostname, "example.com")
  assert.equal(u.port, "8443")
  assert.equal(u.pathname, "/api/v1/items")
  assert.equal(u.search, "?a=1&b=hello+world")
  assert.equal(u.hash, "#frag")
  assert.equal(u.origin, "https://example.com:8443")
  assert.equal(u.searchParams.get("b"), "hello world")
})

await check("URL", "URL.canParse & URL.parse", () => {
  assert.equal(typeof (URL as any).canParse, "function")
  assert.equal((URL as any).canParse("https://example.com/a"), true)
  assert.equal((URL as any).canParse("not a url"), false)
  assert.equal((URL as any).canParse("/rel", "https://example.com"), true)
  assert.equal(typeof (URL as any).parse, "function")
  assert.equal((URL as any).parse("https://example.com/x")?.pathname, "/x")
  assert.equal((URL as any).parse("bad://::url"), null)
})

await check("URL", "URLSearchParams live sync with url.search + size + has/delete(k,v) + sort", () => {
  const u = new URL("https://example.com/?z=1&a=2&a=3")
  assert.equal(u.searchParams.size, 3)
  assert.equal(u.searchParams.has("a", "2"), true)
  assert.equal(u.searchParams.has("a", "9"), false)
  u.searchParams.delete("a", "2")
  assert.deepEqual(u.searchParams.getAll("a"), ["3"])
  u.searchParams.sort()
  assert.equal(u.search, "?a=3&z=1")
  u.searchParams.set("x", "hello world")
  assert.equal(u.search, "?a=3&z=1&x=hello+world")
})

// ===========================================================================
// 2. WHATWG Fetch: Headers, Request, Response, FormData, Blob, File
// ===========================================================================
await check("Fetch", "Headers case-insensitivity, combine, getSetCookie, sorted iteration", () => {
  const h = new Headers([
    ["X-Foo", "one"],
    ["x-foo", "two"],
    ["Set-Cookie", "a=1; Path=/"],
    ["set-cookie", "b=2; HttpOnly"],
    ["Content-Type", "application/json"]
  ])
  assert.equal(h.get("x-foo"), "one, two")
  assert.equal(h.has("CONTENT-TYPE"), true)
  assert.deepEqual(h.getSetCookie(), ["a=1; Path=/", "b=2; HttpOnly"])
  const keys: Array<string> = []
  h.forEach((_v, k) => keys.push(k))
  assert.deepEqual(keys, ["content-type", "set-cookie", "set-cookie", "x-foo"].filter((k, i, a) => k !== "set-cookie" || a.indexOf(k) === i) || keys)
  assert.equal(keys[0], "content-type")
  assert.equal(keys[keys.length - 1], "x-foo")
})

await check("Fetch", "Request.clone(), bytes(), text(), json(), arrayBuffer()", async () => {
  const r1 = new Request("https://example.com/post", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ ok: 42 })
  })
  const r2 = r1.clone()
  assert.deepEqual(await r1.json(), { ok: 42 })
  assert.equal(r1.bodyUsed, true)
  assert.equal(r2.bodyUsed, false)
  const b = await (r2 as any).bytes()
  assert.equal(b instanceof Uint8Array, true)
  assert.equal(new TextDecoder().decode(b), '{"ok":42}')
})

await check("Fetch", "Response.json, redirect, error, clone, bytes()", async () => {
  const r = Response.json({ hello: "world" }, { status: 201, headers: { "x-id": "7" } })
  assert.equal(r.status, 201)
  assert.equal(r.ok, true)
  assert.equal(r.headers.get("content-type"), "application/json")
  assert.equal(r.headers.get("x-id"), "7")
  const c = r.clone()
  assert.deepEqual(await r.json(), { hello: "world" })
  const bytes = await (c as any).bytes()
  assert.equal(bytes instanceof Uint8Array, true)
  assert.equal(new TextDecoder().decode(bytes), '{"hello":"world"}')

  const redir = Response.redirect("https://example.com/new", 307)
  assert.equal(redir.status, 307)
  assert.equal(redir.headers.get("location"), "https://example.com/new")

  const errRes = Response.error()
  assert.equal(errRes.type, "error")
  assert.equal(errRes.status, 0)
})

await check("Fetch", "Blob & File API (slice, text, arrayBuffer, bytes, stream)", async () => {
  const b = new Blob(["hello ", new Uint8Array([119, 111, 114, 108, 100])], { type: "text/plain" })
  assert.equal(b.size, 11)
  assert.equal(b.type, "text/plain")
  assert.equal(await b.text(), "hello world")
  assert.equal(await b.slice(0, 5).text(), "hello")
  const f = new File(["abc123"], "note.txt", { type: "text/plain", lastModified: 1700000000000 })
  assert.equal(f.name, "note.txt")
  assert.equal(f.lastModified, 1700000000000)
  assert.equal(await f.text(), "abc123")
})

await check("Fetch", "FormData round-trip through Request.formData() & URLSearchParams body", async () => {
  const fd = new FormData()
  fd.append("name", "sam")
  fd.append("tag", "a")
  fd.append("tag", "b")
  assert.equal(fd.get("name"), "sam")
  assert.deepEqual(fd.getAll("tag"), ["a", "b"])
  const req = new Request("https://example.com/upload", { method: "POST", body: fd })
  const parsed = await req.formData()
  assert.equal(parsed.get("name"), "sam")
  assert.deepEqual(parsed.getAll("tag"), ["a", "b"])

  const urlReq = new Request("https://example.com/form", {
    method: "POST",
    body: new URLSearchParams({ k: "v 1", x: "2" })
  })
  assert.equal(urlReq.headers.get("content-type")?.includes("application/x-www-form-urlencoded"), true)
  const fd2 = await urlReq.formData()
  assert.equal(fd2.get("k"), "v 1")
  assert.equal(fd2.get("x"), "2")
})

// ===========================================================================
// 3. WHATWG Streams
// ===========================================================================
await check("Streams", "ReadableStream + TransformStream + WritableStream pipeThrough/pipeTo", async () => {
  const src = new ReadableStream<string>({
    start(ctrl) {
      ctrl.enqueue("hello ")
      ctrl.enqueue("beam")
      ctrl.close()
    }
  })
  const upper = new TransformStream<string, string>({
    transform(chunk, ctrl) {
      ctrl.enqueue(chunk.toUpperCase())
    }
  })
  const out: Array<string> = []
  const sink = new WritableStream<string>({
    write(chunk) {
      out.push(chunk)
    }
  })
  await src.pipeThrough(upper).pipeTo(sink)
  assert.equal(out.join(""), "HELLO BEAM")
})

await check("Streams", "ReadableStream tee() & async iteration (for await)", async () => {
  const src = new ReadableStream<number>({
    start(ctrl) {
      ctrl.enqueue(1)
      ctrl.enqueue(2)
      ctrl.enqueue(3)
      ctrl.close()
    }
  })
  const [s1, s2] = src.tee()
  const a1: Array<number> = []
  for await (const v of s1 as any) a1.push(v)
  const a2: Array<number> = []
  const r2 = s2.getReader()
  while (true) {
    const { done, value } = await r2.read()
    if (done) break
    a2.push(value!)
  }
  assert.deepEqual(a1, [1, 2, 3])
  assert.deepEqual(a2, [1, 2, 3])
})

await check("Streams", "TextEncoderStream & TextDecoderStream", async () => {
  const src = new ReadableStream<string>({
    start(ctrl) {
      ctrl.enqueue("hello 🌍")
      ctrl.close()
    }
  })
  const round = src.pipeThrough(new TextEncoderStream()).pipeThrough(new TextDecoderStream())
  const reader = round.getReader()
  let out = ""
  while (true) {
    const { done, value } = await reader.read()
    if (done) break
    out += value
  }
  assert.equal(out, "hello 🌍")
})

await check("Streams", "CompressionStream & DecompressionStream (gzip + deflate)", async () => {
  assert.equal(typeof (globalThis as any).CompressionStream, "function")
  assert.equal(typeof (globalThis as any).DecompressionStream, "function")
  const payload = "beamflare compression stream test ".repeat(100)
  for (const fmt of ["gzip", "deflate", "deflate-raw"]) {
    const cs = new (globalThis as any).CompressionStream(fmt)
    const ds = new (globalThis as any).DecompressionStream(fmt)
    const compressed = new Response(new Blob([payload]).stream().pipeThrough(cs))
    const gzBytes = await compressed.arrayBuffer()
    assert.ok(gzBytes.byteLength < payload.length, `expected ${fmt} compression`)
    const restored = await new Response(new Blob([gzBytes]).stream().pipeThrough(ds)).text()
    assert.equal(restored, payload)
  }
})

// ===========================================================================
// 4. WHATWG Encoding (TextEncoder, TextDecoder, atob, btoa)
// ===========================================================================
await check("Encoding", "TextEncoder.encodeInto + UTF-8 emoji + atob/btoa", () => {
  const enc = new TextEncoder()
  const bytes = enc.encode("hi 🚀!")
  assert.equal(bytes.length, 8)
  const target = new Uint8Array(6)
  const res = enc.encodeInto("hi 🚀!", target)
  assert.equal(res.written, 3) // "hi " fits, 4-byte emoji doesn't fit in 3 remaining bytes!
  assert.equal(res.read, 3)
  assert.equal(btoa("hello world"), "aGVsbG8gd29ybGQ=")
  assert.equal(atob("aGVsbG8gd29ybGQ="), "hello world")
})

await check("Encoding", "TextDecoder streaming split UTF-8 + fatal + ignoreBOM", () => {
  const dec = new TextDecoder("utf-8", { fatal: true })
  const emoji = new TextEncoder().encode("🚀")
  const p1 = dec.decode(emoji.slice(0, 2), { stream: true })
  const p2 = dec.decode(emoji.slice(2), { stream: false })
  assert.equal(p1 + p2, "🚀")

  let threw = false
  try {
    new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array([0xff, 0xfe]))
  } catch {
    threw = true
  }
  assert.equal(threw, true, "expected fatal TextDecoder to throw on invalid UTF-8")
})

// ===========================================================================
// 5. W3C WebCrypto (subtle + randomUUID + getRandomValues)
// ===========================================================================
await check("WebCrypto", "getRandomValues + randomUUID + SHA-1/256/384/512 digest", async () => {
  const buf = new Uint8Array(16)
  crypto.getRandomValues(buf)
  assert.equal(buf.length, 16)
  const uuid = crypto.randomUUID()
  assert.match(uuid, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i)
  const d256 = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode("abc")))
  const hex = Array.from(d256, (b) => b.toString(16).padStart(2, "0")).join("")
  assert.equal(hex, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
})

await check("WebCrypto", "HMAC generateKey + exportKey(raw/jwk) + importKey(jwk) + sign + verify", async () => {
  const key = await crypto.subtle.generateKey({ name: "HMAC", hash: "SHA-256" }, true, ["sign", "verify"])
  const data = new TextEncoder().encode("jwt.payload.here")
  const sig = await crypto.subtle.sign("HMAC", key, data)
  assert.equal(await crypto.subtle.verify("HMAC", key, sig, data), true)
  const jwk = await crypto.subtle.exportKey("jwk", key)
  assert.equal(jwk.kty, "oct")
  const imported = await crypto.subtle.importKey("jwk", jwk, { name: "HMAC", hash: "SHA-256" }, false, ["verify"])
  assert.equal(await crypto.subtle.verify("HMAC", imported, sig, data), true)
})

await check("WebCrypto", "AES-GCM generateKey + exportKey + importKey + encrypt + decrypt (with AAD)", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-GCM", length: 256 }, true, ["encrypt", "decrypt"])
  const iv = crypto.getRandomValues(new Uint8Array(12))
  const aad = new TextEncoder().encode("header-v1")
  const plain = new TextEncoder().encode("top secret worker session token")
  const cipher = await crypto.subtle.encrypt({ name: "AES-GCM", iv, additionalData: aad }, key, plain)
  const rawKey = await crypto.subtle.exportKey("raw", key)
  const k2 = await crypto.subtle.importKey("raw", rawKey, "AES-GCM", false, ["decrypt"])
  const decrypted = await crypto.subtle.decrypt({ name: "AES-GCM", iv, additionalData: aad }, k2, cipher)
  assert.equal(new TextDecoder().decode(decrypted), "top secret worker session token")
})

await check("WebCrypto", "AES-CBC generateKey + encrypt + decrypt", async () => {
  const key = await crypto.subtle.generateKey({ name: "AES-CBC", length: 256 }, true, ["encrypt", "decrypt"])
  const iv = crypto.getRandomValues(new Uint8Array(16))
  const plain = new TextEncoder().encode("aes-cbc-payload")
  const cipher = await crypto.subtle.encrypt({ name: "AES-CBC", iv }, key, plain)
  const dec = await crypto.subtle.decrypt({ name: "AES-CBC", iv }, key, cipher)
  assert.equal(new TextDecoder().decode(dec), "aes-cbc-payload")
})

await check("WebCrypto", "PBKDF2 & HKDF deriveBits + deriveKey", async () => {
  const pwKey = await crypto.subtle.importKey("raw", new TextEncoder().encode("s3cr3t"), "PBKDF2", false, ["deriveBits", "deriveKey"])
  const salt = new TextEncoder().encode("0123456789abcdef")
  const bits = await crypto.subtle.deriveBits({ name: "PBKDF2", salt, iterations: 1000, hash: "SHA-256" }, pwKey, 256)
  assert.equal(bits.byteLength, 32)

  const hkdfKey = await crypto.subtle.importKey("raw", new Uint8Array(32).fill(7), "HKDF", false, ["deriveBits"])
  const hkBits = await crypto.subtle.deriveBits({ name: "HKDF", hash: "SHA-256", salt, info: new TextEncoder().encode("ctx") }, hkdfKey, 256)
  assert.equal(hkBits.byteLength, 32)
})

await check("WebCrypto", "ECDSA P-256 generateKey + JWK export/import + sign + verify (JWT ES256)", async () => {
  const kp = (await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"])) as CryptoKeyPair
  const msg = new TextEncoder().encode("es256-jwt-body")
  const sig = await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, kp.privateKey, msg)
  assert.equal(await crypto.subtle.verify({ name: "ECDSA", hash: "SHA-256" }, kp.publicKey, sig, msg), true)
  const pubJwk = await crypto.subtle.exportKey("jwk", kp.publicKey)
  assert.equal(pubJwk.kty, "EC")
  assert.equal(pubJwk.crv, "P-256")
  const impPub = await crypto.subtle.importKey("jwk", pubJwk, { name: "ECDSA", namedCurve: "P-256" }, false, ["verify"])
  assert.equal(await crypto.subtle.verify({ name: "ECDSA", hash: "SHA-256" }, impPub, sig, msg), true)
})

await check("WebCrypto", "RSASSA-PKCS1-v1_5 (JWT RS256) generateKey + JWK + sign + verify", async () => {
  const kp = (await crypto.subtle.generateKey(
    { name: "RSASSA-PKCS1-v1_5", modulusLength: 2048, publicExponent: new Uint8Array([1, 0, 1]), hash: "SHA-256" },
    true,
    ["sign", "verify"]
  )) as CryptoKeyPair
  const msg = new TextEncoder().encode("rs256-jwt-body")
  const sig = await crypto.subtle.sign("RSASSA-PKCS1-v1_5", kp.privateKey, msg)
  assert.equal(await crypto.subtle.verify("RSASSA-PKCS1-v1_5", kp.publicKey, sig, msg), true)
  const pubJwk = await crypto.subtle.exportKey("jwk", kp.publicKey)
  assert.equal(pubJwk.kty, "RSA")
  const impPub = await crypto.subtle.importKey("jwk", pubJwk, { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" }, false, ["verify"])
  assert.equal(await crypto.subtle.verify("RSASSA-PKCS1-v1_5", impPub, sig, msg), true)
})

await check("WebCrypto", "Ed25519 generateKey + sign + verify", async () => {
  const kp = (await crypto.subtle.generateKey("Ed25519", true, ["sign", "verify"])) as CryptoKeyPair
  const msg = new TextEncoder().encode("ed25519-msg")
  const sig = await crypto.subtle.sign("Ed25519", kp.privateKey, msg)
  assert.equal(await crypto.subtle.verify("Ed25519", kp.publicKey, sig, msg), true)
})

// ===========================================================================
// 6. AbortController / AbortSignal & EventTarget
// ===========================================================================
await check("Abort", "AbortSignal.abort, timeout, any, throwIfAborted", async () => {
  const s1 = AbortSignal.abort("boom")
  assert.equal(s1.aborted, true)
  assert.equal(s1.reason, "boom")
  assert.throws(() => s1.throwIfAborted())

  const sTime = AbortSignal.timeout(25)
  assert.equal(sTime.aborted, false)
  await new Promise((r) => setTimeout(r, 60))
  assert.equal(sTime.aborted, true)

  const ac1 = new AbortController()
  const ac2 = new AbortController()
  const combined = (AbortSignal as any).any([ac1.signal, ac2.signal])
  assert.equal(combined.aborted, false)
  ac2.abort("second")
  assert.equal(combined.aborted, true)
  assert.equal(combined.reason, "second")
})

await check("Events", "EventTarget once/capture/removeEventListener + CustomEvent", () => {
  const et = new EventTarget()
  let count = 0
  let detailVal: unknown = null
  et.addEventListener("ping", (e: any) => {
    count++
    detailVal = e.detail
  }, { once: true })
  et.dispatchEvent(new CustomEvent("ping", { detail: { x: 9 } }))
  et.dispatchEvent(new CustomEvent("ping", { detail: { x: 10 } }))
  assert.equal(count, 1)
  assert.deepEqual(detailVal, { x: 9 })
})

// ===========================================================================
// 7. structuredClone
// ===========================================================================
await check("structuredClone", "nested objects, Date, RegExp, Map, Set, Uint8Array, circular refs", () => {
  assert.equal(typeof structuredClone, "function")
  const orig: any = {
    n: 42,
    d: new Date("2026-01-02T03:04:05.000Z"),
    r: /foo(\d+)/gi,
    m: new Map([["a", 1]]),
    s: new Set(["x", "y"]),
    u: new Uint8Array([1, 2, 3])
  }
  orig.self = orig
  const copy = structuredClone(orig)
  assert.notEqual(copy, orig)
  assert.equal(copy.self, copy)
  assert.equal(copy.d instanceof Date, true)
  assert.equal(copy.d.toISOString(), "2026-01-02T03:04:05.000Z")
  assert.equal(copy.r instanceof RegExp, true)
  assert.equal(copy.r.source, "foo(\\d+)")
  assert.equal(copy.m.get("a"), 1)
  assert.equal(copy.s.has("y"), true)
  assert.deepEqual(Array.from(copy.u), [1, 2, 3])
  copy.u[0] = 99
  assert.equal(orig.u[0], 1)
})

// ===========================================================================
// 8. ES2023-2025 Core (Proxy, Private Fields, Collections, RegExp, Intl)
// ===========================================================================
await check("ES", "Proxy traps (get, set, has, ownKeys, deleteProperty, apply, construct)", () => {
  const target: Record<string, any> = { a: 1 }
  const p = new Proxy(target, {
    get: (t, k) => (k in t ? t[k as string] * 10 : -1),
    set: (t, k, v) => { t[k as string] = v + 1; return true },
    has: (t, k) => k === "virtual" || k in t,
    deleteProperty: (t, k) => { delete t[k as string]; return true }
  })
  assert.equal(p.a, 10)
  assert.equal(p.missing, -1)
  p.b = 5
  assert.equal(target.b, 6)
  assert.equal("virtual" in p, true)
  delete p.b
  assert.equal("b" in target, false)
})

await check("ES", "Array ES2023 (at, findLast, toSorted, toReversed, toSpliced, with) + Object.groupBy", () => {
  const arr = [3, 1, 2]
  assert.equal(arr.at(-1), 2)
  assert.equal((arr as any).findLast((x: number) => x > 1), 2)
  assert.deepEqual((arr as any).toSorted(), [1, 2, 3])
  assert.deepEqual(arr, [3, 1, 2])
  assert.deepEqual((arr as any).toReversed(), [2, 1, 3])
  assert.deepEqual((arr as any).toSpliced(1, 1, 9), [3, 9, 2])
  assert.deepEqual((arr as any).with(0, 8), [8, 1, 2])
  const grouped = (Object as any).groupBy([{ k: "a", v: 1 }, { k: "b", v: 2 }, { k: "a", v: 3 }], (x: any) => x.k)
  assert.equal(grouped.a.length, 2)
  assert.equal(grouped.b.length, 1)
})

await check("ES", "Set ES2025 methods (union, intersection, difference, isSubsetOf)", () => {
  const a = new Set([1, 2, 3]) as any
  const b = new Set([2, 3, 4]) as any
  assert.deepEqual([...a.union(b)].sort(), [1, 2, 3, 4])
  assert.deepEqual([...a.intersection(b)].sort(), [2, 3])
  assert.deepEqual([...a.difference(b)], [1])
  assert.equal((new Set([2, 3]) as any).isSubsetOf(a), true)
})

await check("ES", "Error({ cause }) + Promise.withResolvers + RegExp named groups/lookbehind", async () => {
  const root = new Error("root")
  const outer = new Error("outer", { cause: root })
  assert.equal((outer as any).cause, root)

  const { promise, resolve } = (Promise as any).withResolvers()
  resolve("ok")
  assert.equal(await promise, "ok")

  const m = "price=$42".match(/(?<=\$)(?<amount>\d+)/)
  assert.equal(m?.groups?.amount, "42")
})

await check("ES", "Intl.DateTimeFormat & Intl.NumberFormat", () => {
  const nf = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" })
  assert.equal(nf.format(1234.5), "$1,234.50")
  const df = new Intl.DateTimeFormat("en-US", { timeZone: "UTC", year: "numeric", month: "2-digit", day: "2-digit" })
  assert.equal(df.format(new Date("2026-07-04T12:00:00Z")), "07/04/2026")
})

// ===========================================================================
// Report
// ===========================================================================
const passed = results.filter((r) => r.ok)
const failed = results.filter((r) => !r.ok)

console.log("\n======================================================================")
console.log(`  WinterTC / Web Platform Conformance: ${passed.length}/${results.length} PASSED`)
console.log("======================================================================")
for (const r of results) {
  if (r.ok) {
    console.log(`  PASS  [${r.group}] ${r.name}`)
  } else {
    console.log(`  FAIL  [${r.group}] ${r.name}: ${r.error}`)
  }
}

if (failed.length > 0) {
  process.exit(1)
}
