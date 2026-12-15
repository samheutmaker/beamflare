import type { DurableObjectState } from "./types"

/**
 * Drop-in compatibility base class for `import { DurableObject } from "cloudflare:workers"`.
 *
 * Matches Cloudflare Workers' `DurableObject<Env>` class signature so upstream
 * Durable Object projects run on `beamflare` without code changes.
 */
export class DurableObject<Env = Record<string, unknown>> {
  protected readonly ctx: DurableObjectState
  protected readonly env: Env

  constructor(ctx: DurableObjectState, env: Env) {
    this.ctx = ctx
    this.env = env
  }
}

export class WorkerEntrypoint<Env = Record<string, unknown>> {
  protected readonly ctx: unknown
  protected readonly env: Env

  constructor(ctx: unknown, env: Env) {
    this.ctx = ctx
    this.env = env
  }
}

export class WorkflowEntrypoint<Env = Record<string, unknown>, Params = unknown> {
  protected readonly ctx: unknown
  protected readonly env: Env

  constructor(ctx: unknown, env: Env) {
    this.ctx = ctx
    this.env = env
  }

  run(_event: { readonly payload: Params; readonly timestamp: Date; readonly instanceId: string }, _step: any): Promise<unknown> | unknown {
    return undefined
  }
}

export class NonRetryableError extends Error {
  constructor(message?: string, name = "NonRetryableError") {
    super(message)
    this.name = name
    if (message !== undefined) this.message = String(message)
  }
}

export class RpcTarget {}

export const env: Record<string, unknown> = new Proxy(
  {},
  {
    get(_t, prop) {
      const cur = (globalThis as any).__beamflare_env
      return cur ? cur[prop] : undefined
    },
    has(_t, prop) {
      const cur = (globalThis as any).__beamflare_env
      return cur ? prop in cur : false
    },
    ownKeys() {
      const cur = (globalThis as any).__beamflare_env
      return cur ? Reflect.ownKeys(cur) : []
    },
    getOwnPropertyDescriptor(_t, prop) {
      const cur = (globalThis as any).__beamflare_env
      if (cur && prop in cur) {
        return { configurable: true, enumerable: true, value: cur[prop], writable: true }
      }
      return undefined
    }
  }
)

export function waitUntil(promise: Promise<unknown>): void {
  if (promise && typeof promise.catch === "function") {
    promise.catch(() => {})
  }
}
