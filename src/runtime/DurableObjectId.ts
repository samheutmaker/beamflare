import crypto from "node:crypto"
import type { DurableObjectId } from "../types"

const HEX_64_RE = /^[0-9a-f]{64}$/i
const NAME_ID_CACHE = new Map<string, BeamflareDurableObjectId>()
const MAX_NAME_CACHE = 1024

export class BeamflareDurableObjectId implements DurableObjectId {
  private readonly hex: string
  readonly name?: string

  constructor(hex: string, name?: string) {
    this.hex = hex.toLowerCase()
    if (name !== undefined) {
      this.name = name
    }
  }

  toString(): string {
    return this.hex
  }

  equals(other: DurableObjectId): boolean {
    return this.hex === other.toString().toLowerCase()
  }

  static fromName(bindingName: string, name: string): BeamflareDurableObjectId {
    const cacheKey = `${bindingName}\0${name}`
    const cached = NAME_ID_CACHE.get(cacheKey)
    if (cached !== undefined) return cached
    const hex = crypto
      .createHash("sha256")
      .update(`beamflare:${bindingName}:${name}`)
      .digest("hex")
    const id = new BeamflareDurableObjectId(hex, name)
    if (NAME_ID_CACHE.size >= MAX_NAME_CACHE) {
      const oldest = NAME_ID_CACHE.keys().next().value
      if (oldest !== undefined) NAME_ID_CACHE.delete(oldest)
    }
    NAME_ID_CACHE.set(cacheKey, id)
    return id
  }

  static newUnique(): BeamflareDurableObjectId {
    return new BeamflareDurableObjectId(crypto.randomBytes(32).toString("hex"))
  }

  static fromString(hexId: string): BeamflareDurableObjectId {
    if (!HEX_64_RE.test(hexId)) {
      throw new Error(`Invalid DurableObjectId hex string: "${hexId}" (expected 64 hex chars)`)
    }
    return new BeamflareDurableObjectId(hexId)
  }
}
