import assert from "node:assert/strict"
import net from "node:net"
import { Cause, Effect } from "effect"
import { BeamRuntime } from "@tsbeam/effect"
import { DurableObject, start, type DurableObjectState, type WorkerHandler } from "../src/index"

class FlakyDO extends DurableObject<any> {
  hits = 0
  async fetch(req: Request): Promise<Response> {
    const url = new URL(req.url)
    if (url.pathname === "/throw") {
      throw new Error("boom inside DO fetch")
    }
    this.hits++
    return new Response(JSON.stringify({ hits: this.hits, id: this.ctx.id.toString() }), {
      headers: { "content-type": "application/json" }
    })
  }
  async ping(x: string): Promise<string> {
    return `pong:${x}`
  }
}

const worker: WorkerHandler<any> = {
  async fetch(req, env) {
    const u = new URL(req.url)
    if (u.pathname === "/bad-id") {
      try {
        env.FLAKY.idFromString("not-a-valid-64-hex-id")
        return new Response("should have thrown", { status: 200 })
      } catch (e: any) {
        return new Response(e.message, { status: 400 })
      }
    }
    if (u.pathname === "/bad-rpc") {
      try {
        await env.FLAKY.getByName("a").nonExistentMethod()
        return new Response("should have thrown", { status: 200 })
      } catch (e: any) {
        return new Response(e.message, { status: 404 })
      }
    }
    const name = u.searchParams.get("do") || "default"
    return await env.FLAKY.getByName(name).fetch(req)
  }
}

const rawTcpRequest = (port: number, chunks: ReadonlyArray<string | Buffer>, delayMs = 0): Promise<string> =>
  new Promise((resolve, reject) => {
    const sock = net.createConnection(port, "127.0.0.1", async () => {
      for (const c of chunks) {
        sock.write(c)
        if (delayMs > 0) await new Promise((r) => setTimeout(r, delayMs))
      }
    })
    let out = ""
    sock.on("data", (d: Buffer) => {
      out += d.toString("utf8")
    })
    sock.on("end", () => resolve(out))
    sock.on("close", () => resolve(out))
    sock.on("error", (e) => {
      if (out.length > 0) resolve(out)
      else reject(e)
    })
  })

const main = Effect.scoped(
  Effect.gen(function*() {
    console.log("\nRunning beamflare security, auth & fault-isolation suite...\n")

    const bf = yield* start({
      port: 0,
      apiToken: "super-secret-token-123",
      maxBodyBytes: 1024,
      worker,
      durableObjects: [{ name: "FLAKY", className: "FlakyDO", constructor: FlakyDO }]
    })

    // 1. Auth enforcement on /client/v4/*
    const unauth = yield* Effect.promise(() =>
      fetch(`${bf.url}/client/v4/accounts/local/workers/subdomain`)
    )
    assert.equal(unauth.status, 401)
    const unauthJson = (yield* Effect.promise(() => unauth.json())) as any
    assert.equal(unauthJson.success, false)
    assert.equal(unauthJson.errors[0].code, 10000)

    const wrongTok = yield* Effect.promise(() =>
      fetch(`${bf.url}/client/v4/accounts/local/workers/subdomain`, {
        headers: { authorization: "Bearer wrong" }
      })
    )
    assert.equal(wrongTok.status, 401)

    const authed = yield* Effect.promise(() =>
      fetch(`${bf.url}/client/v4/accounts/local/workers/subdomain`, {
        headers: { authorization: "Bearer super-secret-token-123" }
      })
    )
    assert.equal(authed.status, 200)
    console.log("  PASS  /client/v4/* enforces CLOUDFLARE_API_TOKEN bearer auth (401 vs 200)")

    // 2. Malformed HTTP request line -> 400 Bad Request (node stays healthy)
    const badRes = yield* Effect.promise(() =>
      rawTcpRequest(bf.port, ["GARBAGE_METHOD /bad NOTHTTP\r\nHost: x\r\n\r\n"])
    )
    assert.equal(badRes.startsWith("HTTP/1.1 400"), true)
    console.log("  PASS  Malformed HTTP request cleanly rejected with 400 Bad Request")

    // 3. Oversized headers (>64KiB) -> 431 Request Header Fields Too Large
    const hugeHeader = `GET / HTTP/1.1\r\nHost: localhost\r\nX-Big: ${"A".repeat(70_000)}\r\n\r\n`
    const bigHeadRes = yield* Effect.promise(() => rawTcpRequest(bf.port, [hugeHeader]))
    assert.equal(bigHeadRes.startsWith("HTTP/1.1 431"), true)
    console.log("  PASS  Oversized HTTP headers (>64KiB) rejected with 431")

    // 4. Oversized body (>maxBodyBytes=1024) -> 413 Payload Too Large
    const bigBodyRes = yield* Effect.promise(() =>
      rawTcpRequest(bf.port, [
        `POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4096\r\n\r\n` + "B".repeat(4096)
      ])
    )
    assert.equal(bigBodyRes.startsWith("HTTP/1.1 413"), true)
    console.log("  PASS  Oversized HTTP body rejected with 413 Payload Too Large")

    // 5. Trickle / fragmented TCP request arrives cleanly
    const trickleRes = yield* Effect.promise(() =>
      rawTcpRequest(bf.port, ["GET /ok?do=trickle ", "HTTP/1.1\r\nHost: ", "localhost\r\n\r\n"], 5)
    )
    assert.equal(trickleRes.includes("HTTP/1.1 200 OK"), true)
    assert.equal(trickleRes.includes('"hits":1'), true)
    console.log("  PASS  Fragmented / trickled TCP HTTP request reassembled cleanly")

    // 6. Abrupt client disconnect mid-header does not crash Gateway
    yield* Effect.promise(
      () =>
        new Promise<void>((resolve) => {
          const s = net.createConnection(bf.port, "127.0.0.1", () => {
            s.write("GET /partial ")
            s.destroy()
            setTimeout(resolve, 30)
          })
          s.on("error", () => resolve())
        })
    )
    const afterReset = yield* Effect.promise(() => fetch(`${bf.url}/ok?do=trickle`))
    assert.equal(afterReset.status, 200)
    console.log("  PASS  Abrupt client TCP reset mid-request handled with zero server impact")

    // 7. Fault isolation: throwing inside DO A returns 500 without harming DO B or DO A's future requests
    const errRes = yield* Effect.promise(() => fetch(`${bf.url}/throw?do=alpha`))
    assert.equal(errRes.status, 500)
    const siblingRes = yield* Effect.promise(() => fetch(`${bf.url}/ok?do=beta`))
    assert.equal(siblingRes.status, 200)
    const alphaRecover = yield* Effect.promise(() => fetch(`${bf.url}/ok?do=alpha`))
    assert.equal(alphaRecover.status, 200)
    console.log("  PASS  Uncaught DO exception isolated cleanly (sibling & recovery unaffected)")

    // 8. Invalid DurableObjectId & nonexistent RPC method return clean errors
    const badIdRes = yield* Effect.promise(() => fetch(`${bf.url}/bad-id`))
    assert.equal(badIdRes.status, 400)
    const badRpcRes = yield* Effect.promise(() => fetch(`${bf.url}/bad-rpc`))
    assert.equal(badRpcRes.status, 404)
    console.log("  PASS  Invalid DO hex ID (400) and unknown RPC method (404) handled cleanly")

    console.log("\nAll 8 security, auth & fault-isolation tests PASSED!\n")
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.sync(() => {
        console.error("SECURITY SUITE FAILED:\n", Cause.pretty(cause))
      }).pipe(Effect.andThen(Effect.fail(new Error("Security suite failed"))))
    )
  )
)

BeamRuntime.runMain(main)
