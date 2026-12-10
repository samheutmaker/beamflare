/**
 * Standard 5-field Cloudflare Workers Cron Trigger parser & cluster-wide
 * leader-elected scheduler (`scheduled(controller, env, ctx)`).
 *
 * Uses Rendezvous Hashing (`ownerFor`) so each cron fires **exactly once**
 * across an N-node BEAM cluster, with automatic failover if the owning node dies.
 */

export interface ScriptScheduleEntry {
  readonly scriptName: string
  readonly crons: ReadonlyArray<string>
  readonly updatedAt: number
}

const parseCronField = (field: string, min: number, max: number): Set<number> => {
  const out = new Set<number>()
  for (const part of field.trim().split(",")) {
    const trimmed = part.trim()
    if (!trimmed) continue
    const [rangePart, stepStr] = trimmed.split("/")
    const step = stepStr ? Math.max(1, parseInt(stepStr, 10) || 1) : 1
    let start = min
    let end = max
    if (rangePart !== "*") {
      if (rangePart.includes("-")) {
        const [a, b] = rangePart.split("-")
        start = Math.max(min, parseInt(a, 10))
        end = Math.min(max, parseInt(b, 10))
      } else {
        const v = parseInt(rangePart, 10)
        if (!Number.isNaN(v) && v >= min && v <= max) {
          start = v
          end = stepStr ? max : v
        } else {
          continue
        }
      }
    }
    for (let i = start; i <= end; i += step) {
      out.add(i)
    }
  }
  return out
}

export const matchesCronExpression = (expr: string, date: Date): boolean => {
  const trimmed = expr.trim()
  // Special fast-tick syntax `@every <N>ms` or `@every <N>s` for tests & sub-minute jobs
  if (trimmed.startsWith("@every ")) return true
  const parts = trimmed.split(/\s+/)
  if (parts.length !== 5) return false
  const [minF, hourF, domF, monF, dowF] = parts
  const mins = parseCronField(minF, 0, 59)
  const hours = parseCronField(hourF, 0, 23)
  const doms = parseCronField(domF, 1, 31)
  const mons = parseCronField(monF, 1, 12)
  const dows = parseCronField(dowF, 0, 6)

  return (
    mins.has(date.getUTCMinutes()) &&
    hours.has(date.getUTCHours()) &&
    doms.has(date.getUTCDate()) &&
    mons.has(date.getUTCMonth() + 1) &&
    dows.has(date.getUTCDay())
  )
}

const parseEveryIntervalMs = (expr: string): number | null => {
  const m = expr.trim().match(/^@every\s+(\d+)(ms|s)$/i)
  if (!m) return null
  const val = Number(m[1])
  return m[2].toLowerCase() === "s" ? val * 1000 : val
}

export interface CronSchedulerOptions {
  readonly selfNode: string
  readonly getLiveNodes: () => ReadonlyArray<string>
  readonly ownerFor: (bindingName: string, key: string, nodes: ReadonlyArray<string>) => string
  readonly onFire: (scriptName: string, cron: string, scheduledTime: number) => Promise<void>
  readonly tickIntervalMs?: number
}

export class CronScheduler {
  private readonly schedules = new Map<string, ScriptScheduleEntry>()
  private readonly lastFiredSlot = new Map<string, number>()
  private timer: ReturnType<typeof setInterval> | null = null
  private readonly opts: CronSchedulerOptions

  constructor(opts: CronSchedulerOptions) {
    this.opts = opts
  }

  setScriptSchedules(scriptName: string, crons: ReadonlyArray<string>): ScriptScheduleEntry {
    const entry: ScriptScheduleEntry = {
      scriptName,
      crons: [...crons],
      updatedAt: Date.now()
    }
    if (crons.length === 0) {
      this.schedules.delete(scriptName)
    } else {
      this.schedules.set(scriptName, entry)
    }
    return entry
  }

  loadAll(entries: ReadonlyArray<ScriptScheduleEntry>): void {
    for (const e of entries) {
      if (e?.scriptName && Array.isArray(e.crons) && e.crons.length > 0) {
        this.schedules.set(e.scriptName, e)
      }
    }
  }

  list(): ReadonlyArray<ScriptScheduleEntry> {
    return [...this.schedules.values()]
  }

  start(): void {
    if (this.timer) return
    const interval = this.opts.tickIntervalMs ?? 250
    this.timer = setInterval(() => {
      void this.tick()
    }, interval)
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer)
      this.timer = null
    }
  }

  private async tick(): Promise<void> {
    if (this.schedules.size === 0) return
    const now = Date.now()
    const nowDate = new Date(now)
    const minuteBucket = Math.floor(now / 60_000)
    const liveNodes = this.opts.getLiveNodes()

    for (const entry of this.schedules.values()) {
      for (const cron of entry.crons) {
        const key = `${entry.scriptName}:${cron}`
        const everyMs = parseEveryIntervalMs(cron)
        let bucket: number
        if (everyMs !== null) {
          bucket = Math.floor(now / Math.max(50, everyMs))
        } else {
          if (!matchesCronExpression(cron, nowDate)) continue
          bucket = minuteBucket
        }

        if (this.lastFiredSlot.get(key) === bucket) continue
        this.lastFiredSlot.set(key, bucket)

        // Leader election via Rendezvous Hashing: ONLY the single owning node fires this cron!
        const owner = this.opts.ownerFor("__bf_cron", key, liveNodes)
        if (owner !== this.opts.selfNode) continue

        const scheduledTime = everyMs !== null ? bucket * everyMs : bucket * 60_000
        void this.opts.onFire(entry.scriptName, cron, scheduledTime).catch((err) => {
          console.error(`[beamflare] cron error (${entry.scriptName} '${cron}'):`, err)
        })
      }
    }
  }
}
