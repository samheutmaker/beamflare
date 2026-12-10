/**
 * Cloudflare-compatible `Host` + path Route Table.
 *
 * Supports both:
 *  - Custom domains (`flags.inference.net` -> matches `flags.inference.net/*`)
 *  - Route patterns (`flags.inference.net/*`, `api.inference.net/v1/*`, `*.inference.net/mcp*`)
 *
 * Precedence follows Cloudflare Workers route specificity:
 *  1. Exact hostname beats wildcard hostname (`*.domain`)
 *  2. Longer fixed path prefix beats shorter prefix
 *  3. Exact path beats wildcard suffix (`*`)
 */

export interface RouteEntry {
  readonly id: string
  readonly pattern: string
  readonly scriptName: string
  readonly kind: "route" | "custom_domain"
  readonly zoneId?: string
  readonly createdAt: number
}

interface CompiledRoute {
  readonly entry: RouteEntry
  readonly hostPattern: string
  readonly isWildcardHost: boolean
  readonly hostSuffix: string
  readonly pathPrefix: string
  readonly pathWildcard: boolean
  readonly specificity: number
}

const stripPort = (hostHeader: string): string => {
  const lower = hostHeader.trim().toLowerCase()
  if (lower.startsWith("[")) {
    const end = lower.indexOf("]")
    return end >= 0 ? lower.slice(0, end + 1) : lower
  }
  const colon = lower.indexOf(":")
  return colon >= 0 ? lower.slice(0, colon) : lower
}

const compileRoute = (entry: RouteEntry): CompiledRoute => {
  let raw = entry.pattern.trim()
  raw = raw.replace(/^https?:\/\//i, "")

  let hostPart = raw
  let pathPart = "/*"
  const slashIdx = raw.indexOf("/")
  if (slashIdx >= 0) {
    hostPart = raw.slice(0, slashIdx)
    pathPart = raw.slice(slashIdx) || "/"
  } else if (entry.kind === "custom_domain") {
    pathPart = "/*"
  }

  const hostPattern = stripPort(hostPart)
  const isWildcardHost = hostPattern.startsWith("*.") || hostPattern === "*"
  const hostSuffix = hostPattern.startsWith("*.") ? hostPattern.slice(1) : ""

  const pathWildcard = pathPart.endsWith("*")
  const pathPrefix = pathWildcard ? pathPart.slice(0, -1) : pathPart

  // Specificity score: exact host (10000) > wildcard host (1000 * suffix len) + exact path (500) + path prefix len
  const hostScore = isWildcardHost ? (hostPattern === "*" ? 0 : 1000 + hostSuffix.length * 10) : 100000
  const pathScore = pathPrefix.length * 10 + (pathWildcard ? 0 : 5)

  return {
    entry,
    hostPattern,
    isWildcardHost,
    hostSuffix,
    pathPrefix,
    pathWildcard,
    specificity: hostScore + pathScore
  }
}

export class RouteTable {
  private readonly byId = new Map<string, CompiledRoute>()
  private sorted: Array<CompiledRoute> = []

  private rebuild(): void {
    this.sorted = [...this.byId.values()].sort((a, b) => b.specificity - a.specificity)
  }

  upsert(entry: RouteEntry): RouteEntry {
    // Deduplicate identical pattern+kind entries by replacing prior route for the same pattern
    for (const [existingId, compiled] of this.byId.entries()) {
      if (compiled.entry.pattern.toLowerCase() === entry.pattern.toLowerCase() && existingId !== entry.id) {
        this.byId.delete(existingId)
      }
    }
    this.byId.set(entry.id, compileRoute(entry))
    this.rebuild()
    return entry
  }

  delete(id: string): boolean {
    const removed = this.byId.delete(id)
    if (removed) this.rebuild()
    return removed
  }

  list(): ReadonlyArray<RouteEntry> {
    return this.sorted.map((c) => c.entry)
  }

  loadAll(entries: ReadonlyArray<RouteEntry>): void {
    for (const e of entries) {
      if (e?.id && e?.pattern && e?.scriptName) {
        this.byId.set(e.id, compileRoute(e))
      }
    }
    this.rebuild()
  }

  match(hostHeader: string, pathname: string): RouteEntry | undefined {
    if (this.sorted.length === 0) return undefined
    const host = stripPort(hostHeader)
    const cleanPath = pathname.split("?")[0] || "/"

    for (const c of this.sorted) {
      if (c.isWildcardHost) {
        if (c.hostPattern !== "*") {
          // `*.example.com` matches `a.example.com` and `a.b.example.com` (not bare `example.com`)
          if (!host.endsWith(c.hostSuffix) || host.length <= c.hostSuffix.length) continue
        }
      } else {
        if (host !== c.hostPattern) continue
      }

      if (c.pathWildcard) {
        if (c.pathPrefix === "" || c.pathPrefix === "/" || cleanPath.startsWith(c.pathPrefix)) {
          return c.entry
        }
      } else {
        if (cleanPath === c.pathPrefix) {
          return c.entry
        }
      }
    }
    return undefined
  }
}
