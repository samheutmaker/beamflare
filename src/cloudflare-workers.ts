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
