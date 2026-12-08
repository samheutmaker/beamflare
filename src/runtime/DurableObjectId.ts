import crypto from "node:crypto"
import type { DurableObjectId } from "../types"

const HEX_64_RE = /^[0-9a-f]{64}$/i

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
    const hex = crypto
      .createHash("sha256")
      .update(`beamflare:${bindingName}:${name}`)
      .digest("hex")
    return new BeamflareDurableObjectId(hex, name)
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
