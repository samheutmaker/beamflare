import crypto from "node:crypto"
import fs from "node:fs"
import path from "node:path"
import type { ExecutionContext } from "../types"

export type WorkflowStatusKind =
  | "queued"
  | "running"
  | "paused"
  | "errored"
  | "terminated"
  | "complete"
  | "waiting"
  | "waitingForPause"
  | "unknown"

export interface WorkflowInstanceError {
  readonly name: string
  readonly message: string
}

export interface WorkflowInstanceStatus {
  readonly status: WorkflowStatusKind
  readonly error?: WorkflowInstanceError
  readonly output?: unknown
}

export interface WorkflowEvent<Payload = unknown> {
  readonly payload: Payload
  readonly timestamp: Date
  readonly instanceId: string
}

export interface WorkflowReceivedEvent<Payload = unknown> {
  readonly payload: Payload
  readonly timestamp: Date
  readonly type: string
}

export interface WorkflowStepRetryConfig {
  readonly limit: number
  readonly delay: string | number
  readonly backoff?: "constant" | "linear" | "exponential"
}

export interface WorkflowStepConfig {
  readonly retries?: WorkflowStepRetryConfig
  readonly timeout?: string | number
}

export interface WorkflowWaitForEventOptions {
  readonly type: string
  readonly timeout?: string | number
}

export interface WorkflowStep {
  do<T>(name: string, callback: () => Promise<T> | T): Promise<T>
  do<T>(name: string, config: WorkflowStepConfig, callback: () => Promise<T> | T): Promise<T>
  sleep(name: string, duration: string | number): Promise<void>
  sleepUntil(name: string, timestamp: Date | number): Promise<void>
  waitForEvent<T = unknown>(
    name: string,
    options: WorkflowWaitForEventOptions
  ): Promise<WorkflowReceivedEvent<T>>
}

export interface WorkflowInstance {
  readonly id: string
  pause(): Promise<void>
  resume(): Promise<void>
  terminate(): Promise<void>
  restart(): Promise<void>
  status(): Promise<WorkflowInstanceStatus>
  sendEvent(options: { readonly type: string; readonly payload?: unknown }): Promise<void>
}

export interface WorkflowCreateOptions<Params = unknown> {
  readonly id?: string
  readonly params?: Params
}

export interface WorkflowBinding<Params = unknown> {
  create(options?: WorkflowCreateOptions<Params>): Promise<WorkflowInstance>
  createBatch(batch: ReadonlyArray<WorkflowCreateOptions<Params>>): Promise<Array<WorkflowInstance>>
  get(id: string): Promise<WorkflowInstance>
}

export interface WorkflowStats {
  readonly workflowName: string
  readonly total: number
  readonly running: number
  readonly waiting: number
  readonly paused: number
  readonly complete: number
  readonly errored: number
  readonly terminated: number
}

export class NonRetryableError extends Error {
  constructor(message?: string, name = "NonRetryableError") {
    super(message)
    this.name = name
    if (message !== undefined) this.message = String(message)
  }
}

class WorkflowTerminatedSignal extends Error {
  constructor() {
    super("Workflow instance terminated")
    this.name = "WorkflowTerminatedSignal"
  }
}

const DURATION_UNITS_MS: Record<string, number> = {
  ms: 1,
  millisecond: 1,
  milliseconds: 1,
  s: 1000,
  sec: 1000,
  secs: 1000,
  second: 1000,
  seconds: 1000,
  m: 60_000,
  min: 60_000,
  mins: 60_000,
  minute: 60_000,
  minutes: 60_000,
  h: 3_600_000,
  hr: 3_600_000,
  hrs: 3_600_000,
  hour: 3_600_000,
  hours: 3_600_000,
  d: 86_400_000,
  day: 86_400_000,
  days: 86_400_000,
  w: 604_800_000,
  week: 604_800_000,
  weeks: 604_800_000
}

export function parseWorkflowDurationMs(value: string | number, numericUnit: "ms" | "seconds" = "ms"): number {
  if (typeof value === "number") {
    if (!Number.isFinite(value) || value < 0) return 0
    return numericUnit === "seconds" ? Math.round(value * 1000) : Math.round(value)
  }
  const trimmed = String(value ?? "").trim().toLowerCase()
  if (!trimmed) return 0
  const m = trimmed.match(/^(\d+(?:\.\d+)?)\s*([a-z]+)?$/)
  if (!m) {
    throw new Error(`Invalid workflow duration: '${value}'`)
  }
  const amount = Number(m[1])
  const unit = m[2]
  if (!unit) {
    return numericUnit === "seconds" ? Math.round(amount * 1000) : Math.round(amount)
  }
  const mult = DURATION_UNITS_MS[unit]
  if (!mult) {
    throw new Error(`Unknown workflow duration unit '${unit}' in '${value}'`)
  }
  return Math.round(amount * mult)
}

interface PersistedStepEntry {
  readonly kind: "do" | "sleep" | "event"
  readonly output: unknown
  readonly completedAtMs: number
}

interface BufferedWorkflowEvent {
  readonly type: string
  readonly payload: unknown
  readonly timestampMs: number
}

interface WorkflowInstanceRecord {
  readonly workflowName: string
  readonly className: string
  readonly scriptName: string
  readonly id: string
  readonly params: unknown
  readonly createdAtMs: number
  status: WorkflowStatusKind
  output?: unknown
  error?: WorkflowInstanceError
  steps: Record<string, PersistedStepEntry>
  pendingEvents: Array<BufferedWorkflowEvent>
  pauseRequested: boolean
  terminated: boolean
  runGeneration: number
  resumeResolvers: Array<() => void>
  eventWaiters: Array<{
    readonly type: string
    readonly resolve: (ev: BufferedWorkflowEvent) => void
    readonly reject: (err: Error) => void
  }>
  cancelSleeps: Array<() => void>
}

export interface WorkflowEngineOptions {
  readonly dataDir: string
  readonly resolveEntrypoint: (
    scriptName: string,
    className: string
  ) => { readonly ctor: new (ctx: ExecutionContext, env: any) => any; readonly env: any } | undefined
  readonly onEvent?: (kind: string, summary: string, data?: Record<string, unknown>) => void
}

const cloneValue = <T>(v: T): T => {
  if (v === undefined || v === null || typeof v !== "object") return v
  try {
    return JSON.parse(JSON.stringify(v))
  } catch {
    return v
  }
}

export class WorkflowEngine {
  private readonly dataDir: string
  private readonly resolveEntrypoint: WorkflowEngineOptions["resolveEntrypoint"]
  private readonly onEvent?: WorkflowEngineOptions["onEvent"]
  private readonly instances = new Map<string, WorkflowInstanceRecord>()

  constructor(options: WorkflowEngineOptions) {
    this.dataDir = options.dataDir
    this.resolveEntrypoint = options.resolveEntrypoint
    this.onEvent = options.onEvent
    this.restoreFromDisk()
  }

  private instanceKey(workflowName: string, id: string): string {
    return `${workflowName}:${id}`
  }

  private instanceDir(workflowName: string): string | null {
    if (!this.dataDir || this.dataDir === ":memory:") return null
    const safeWf = workflowName.replace(/[^a-zA-Z0-9._-]/g, "_")
    return path.join(this.dataDir, "workflows", safeWf)
  }

  private persistRecord(rec: WorkflowInstanceRecord): void {
    const dir = this.instanceDir(rec.workflowName)
    if (!dir) return
    try {
      fs.mkdirSync(dir, { recursive: true })
      const safeId = rec.id.replace(/[^a-zA-Z0-9._-]/g, "_")
      const target = path.join(dir, `${safeId}.json`)
      const tmp = `${target}.${process.pid}.${Date.now()}.tmp`
      const snapshot = {
        workflowName: rec.workflowName,
        className: rec.className,
        scriptName: rec.scriptName,
        id: rec.id,
        params: rec.params,
        createdAtMs: rec.createdAtMs,
        status: rec.status,
        output: rec.output,
        error: rec.error,
        steps: rec.steps,
        pendingEvents: rec.pendingEvents
      }
      fs.writeFileSync(tmp, JSON.stringify(snapshot), "utf8")
      fs.renameSync(tmp, target)
    } catch {}
  }

  private restoreFromDisk(): void {
    if (!this.dataDir || this.dataDir === ":memory:") return
    const root = path.join(this.dataDir, "workflows")
    if (!fs.existsSync(root)) return
    try {
      for (const wfDir of fs.readdirSync(root)) {
        const fullWf = path.join(root, wfDir)
        if (!fs.statSync(fullWf).isDirectory()) continue
        for (const f of fs.readdirSync(fullWf)) {
          if (!f.endsWith(".json")) continue
          try {
            const raw = JSON.parse(fs.readFileSync(path.join(fullWf, f), "utf8"))
            if (!raw?.workflowName || !raw?.id) continue
            const rec: WorkflowInstanceRecord = {
              workflowName: String(raw.workflowName),
              className: String(raw.className || ""),
              scriptName: String(raw.scriptName || ""),
              id: String(raw.id),
              params: raw.params,
              createdAtMs: Number(raw.createdAtMs || Date.now()),
              status: raw.status || "unknown",
              output: raw.output,
              error: raw.error,
              steps: raw.steps && typeof raw.steps === "object" ? raw.steps : {},
              pendingEvents: Array.isArray(raw.pendingEvents) ? raw.pendingEvents : [],
              pauseRequested: raw.status === "paused",
              terminated: raw.status === "terminated",
              runGeneration: 1,
              resumeResolvers: [],
              eventWaiters: [],
              cancelSleeps: []
            }
            this.instances.set(this.instanceKey(rec.workflowName, rec.id), rec)
          } catch {}
        }
      }
    } catch {}
  }

  public createBinding<Params = unknown>(config: {
    readonly workflowName: string
    readonly className: string
    readonly scriptName: string
  }): WorkflowBinding<Params> {
    return {
      create: async (options?: WorkflowCreateOptions<Params>): Promise<WorkflowInstance> => {
        const id = options?.id ? String(options.id) : crypto.randomUUID()
        const key = this.instanceKey(config.workflowName, id)
        if (this.instances.has(key)) {
          throw new Error(`Workflow instance '${id}' already exists for workflow '${config.workflowName}'`)
        }
        const rec: WorkflowInstanceRecord = {
          workflowName: config.workflowName,
          className: config.className,
          scriptName: config.scriptName,
          id,
          params: cloneValue(options?.params),
          createdAtMs: Date.now(),
          status: "queued",
          steps: {},
          pendingEvents: [],
          pauseRequested: false,
          terminated: false,
          runGeneration: 1,
          resumeResolvers: [],
          eventWaiters: [],
          cancelSleeps: []
        }
        this.instances.set(key, rec)
        this.persistRecord(rec)
        this.startExecution(rec)
        return this.makeHandle(rec)
      },

      createBatch: async (batch: ReadonlyArray<WorkflowCreateOptions<Params>>): Promise<Array<WorkflowInstance>> => {
        const out: Array<WorkflowInstance> = []
        for (const item of batch) {
          const inst = await this.createBinding<Params>(config).create(item)
          out.push(inst)
        }
        return out
      },

      get: async (id: string): Promise<WorkflowInstance> => {
        const rec = this.instances.get(this.instanceKey(config.workflowName, String(id)))
        if (!rec) {
          throw new Error(`Workflow instance '${id}' not found for workflow '${config.workflowName}'`)
        }
        return this.makeHandle(rec)
      }
    }
  }

  private makeHandle(rec: WorkflowInstanceRecord): WorkflowInstance {
    return {
      id: rec.id,
      status: async (): Promise<WorkflowInstanceStatus> => {
        const out: WorkflowInstanceStatus = {
          status: rec.status,
          ...(rec.error !== undefined ? { error: rec.error } : {}),
          ...(rec.output !== undefined ? { output: cloneValue(rec.output) } : {})
        }
        return out
      },
      pause: async (): Promise<void> => {
        if (rec.status === "complete" || rec.status === "errored" || rec.status === "terminated") return
        rec.pauseRequested = true
        if (rec.status === "running") {
          rec.status = "waitingForPause"
        } else if (rec.status === "queued" || rec.status === "waiting") {
          rec.status = "paused"
        }
        this.persistRecord(rec)
      },
      resume: async (): Promise<void> => {
        if (!rec.pauseRequested && rec.status !== "paused" && rec.status !== "waitingForPause") return
        rec.pauseRequested = false
        if (rec.status === "paused" || rec.status === "waitingForPause") {
          rec.status = "running"
        }
        this.persistRecord(rec)
        const resolvers = rec.resumeResolvers.splice(0)
        for (const r of resolvers) r()
      },
      terminate: async (): Promise<void> => {
        if (rec.status === "complete" || rec.status === "terminated") return
        rec.terminated = true
        rec.pauseRequested = false
        rec.status = "terminated"
        this.persistRecord(rec)
        this.abortWaiters(rec, new WorkflowTerminatedSignal())
      },
      restart: async (): Promise<void> => {
        // Cancel any active run cleanly and start a fresh generation
        rec.runGeneration += 1
        rec.terminated = false
        rec.pauseRequested = false
        rec.error = undefined
        rec.output = undefined
        rec.steps = {}
        rec.pendingEvents = []
        rec.status = "queued"
        this.abortWaiters(rec, new WorkflowTerminatedSignal())
        this.persistRecord(rec)
        this.startExecution(rec)
      },
      sendEvent: async (options: { readonly type: string; readonly payload?: unknown }): Promise<void> => {
        const type = String(options.type)
        const ev: BufferedWorkflowEvent = {
          type,
          payload: cloneValue(options.payload),
          timestampMs: Date.now()
        }
        const idx = rec.eventWaiters.findIndex((w) => w.type === type)
        if (idx >= 0) {
          const [waiter] = rec.eventWaiters.splice(idx, 1)
          waiter.resolve(ev)
        } else {
          rec.pendingEvents.push(ev)
          this.persistRecord(rec)
        }
      }
    }
  }

  private abortWaiters(rec: WorkflowInstanceRecord, err: Error): void {
    const sleepers = rec.cancelSleeps.splice(0)
    for (const c of sleepers) {
      try {
        c()
      } catch {}
    }
    const waiters = rec.eventWaiters.splice(0)
    for (const w of waiters) {
      try {
        w.reject(err)
      } catch {}
    }
    const resumes = rec.resumeResolvers.splice(0)
    for (const r of resumes) {
      try {
        r()
      } catch {}
    }
  }

  private checkControl(rec: WorkflowInstanceRecord, gen: number): Promise<void> | void {
    if (rec.terminated || rec.runGeneration !== gen) {
      throw new WorkflowTerminatedSignal()
    }
    if (rec.pauseRequested) {
      rec.status = "paused"
      this.persistRecord(rec)
      return new Promise<void>((resolve, reject) => {
        rec.resumeResolvers.push(() => {
          if (rec.terminated || rec.runGeneration !== gen) {
            reject(new WorkflowTerminatedSignal())
          } else {
            resolve()
          }
        })
      })
    }
  }

  private sleepCancelable(rec: WorkflowInstanceRecord, gen: number, ms: number): Promise<void> {
    if (ms <= 0) return Promise.resolve()
    return new Promise<void>((resolve, reject) => {
      let settled = false
      const cancel = () => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        reject(new WorkflowTerminatedSignal())
      }
      const timer = setTimeout(() => {
        if (settled) return
        settled = true
        const idx = rec.cancelSleeps.indexOf(cancel)
        if (idx >= 0) rec.cancelSleeps.splice(idx, 1)
        if (rec.terminated || rec.runGeneration !== gen) {
          reject(new WorkflowTerminatedSignal())
        } else {
          resolve()
        }
      }, ms)
      rec.cancelSleeps.push(cancel)
    })
  }

  private startExecution(rec: WorkflowInstanceRecord): void {
    const gen = rec.runGeneration
    setTimeout(() => {
      void this.executeInstance(rec, gen)
    }, 0)
  }

  private async executeInstance(rec: WorkflowInstanceRecord, gen: number): Promise<void> {
    if (rec.terminated || rec.runGeneration !== gen) return
    const resolved = this.resolveEntrypoint(rec.scriptName, rec.className)
    if (!resolved) {
      rec.status = "errored"
      rec.error = {
        name: "Error",
        message: `Workflow entrypoint '${rec.className}' not found on script '${rec.scriptName}'`
      }
      this.persistRecord(rec)
      return
    }

    rec.status = "running"
    this.persistRecord(rec)
    this.onEvent?.("workflow_start", `workflow[${rec.workflowName}] start ${rec.id}`, {
      workflowName: rec.workflowName,
      instanceId: rec.id
    })

    const waitUntilPromises: Array<Promise<unknown>> = []
    const ctx: ExecutionContext = {
      waitUntil: (p: Promise<unknown>) => {
        if (p && typeof p.catch === "function") {
          waitUntilPromises.push(p.catch(() => {}))
        }
      },
      passThroughOnException: () => {}
    }

    const step: WorkflowStep = {
      do: async <T>(
        name: string,
        configOrCb: WorkflowStepConfig | (() => Promise<T> | T),
        maybeCb?: () => Promise<T> | T
      ): Promise<T> => {
        const ctrl = this.checkControl(rec, gen)
        if (ctrl) await ctrl

        const cached = rec.steps[name]
        if (cached) {
          return cloneValue(cached.output) as T
        }

        const cfg: WorkflowStepConfig = typeof configOrCb === "function" ? {} : configOrCb || {}
        const cb: () => Promise<T> | T = typeof configOrCb === "function" ? configOrCb : (maybeCb as any)
        const maxRetries = Math.max(0, cfg.retries?.limit ?? 5)
        const baseDelayMs = cfg.retries?.delay !== undefined ? parseWorkflowDurationMs(cfg.retries.delay, "ms") : 50
        const backoff = cfg.retries?.backoff ?? "constant"
        const timeoutMs = cfg.timeout !== undefined ? parseWorkflowDurationMs(cfg.timeout, "ms") : 0

        let attempt = 0
        while (true) {
          const c2 = this.checkControl(rec, gen)
          if (c2) await c2
          try {
            let result: T
            if (timeoutMs > 0) {
              result = await Promise.race([
                Promise.resolve().then(() => cb()),
                new Promise<never>((_, rej) =>
                  setTimeout(() => rej(new Error(`Step '${name}' timed out after ${timeoutMs}ms`)), timeoutMs)
                )
              ])
            } else {
              result = await cb()
            }
            if (rec.terminated || rec.runGeneration !== gen) {
              throw new WorkflowTerminatedSignal()
            }
            rec.steps[name] = {
              kind: "do",
              output: cloneValue(result),
              completedAtMs: Date.now()
            }
            this.persistRecord(rec)
            const cAfter = this.checkControl(rec, gen)
            if (cAfter) await cAfter
            return result
          } catch (err: any) {
            if (err instanceof WorkflowTerminatedSignal) throw err
            const nonRetryable =
              err instanceof NonRetryableError ||
              err?.name === "NonRetryableError" ||
              err?.constructor?.name === "NonRetryableError"
            if (nonRetryable || attempt >= maxRetries) {
              throw err
            }
            attempt += 1
            let delayMs = baseDelayMs
            if (backoff === "linear") delayMs = baseDelayMs * attempt
            else if (backoff === "exponential") delayMs = baseDelayMs * Math.pow(2, attempt - 1)
            await this.sleepCancelable(rec, gen, Math.min(delayMs, 30_000))
          }
        }
      },

      sleep: async (name: string, duration: string | number): Promise<void> => {
        const ctrl = this.checkControl(rec, gen)
        if (ctrl) await ctrl
        if (rec.steps[name]) return
        const ms = parseWorkflowDurationMs(duration, "seconds")
        await this.sleepCancelable(rec, gen, ms)
        rec.steps[name] = { kind: "sleep", output: null, completedAtMs: Date.now() }
        this.persistRecord(rec)
        const cAfter = this.checkControl(rec, gen)
        if (cAfter) await cAfter
      },

      sleepUntil: async (name: string, timestamp: Date | number): Promise<void> => {
        const ctrl = this.checkControl(rec, gen)
        if (ctrl) await ctrl
        if (rec.steps[name]) return
        const targetMs = timestamp instanceof Date ? timestamp.getTime() : Number(timestamp)
        const delayMs = Math.max(0, targetMs - Date.now())
        await this.sleepCancelable(rec, gen, delayMs)
        rec.steps[name] = { kind: "sleep", output: null, completedAtMs: Date.now() }
        this.persistRecord(rec)
        const cAfter = this.checkControl(rec, gen)
        if (cAfter) await cAfter
      },

      waitForEvent: async <T = unknown>(
        name: string,
        options: WorkflowWaitForEventOptions
      ): Promise<WorkflowReceivedEvent<T>> => {
        const ctrl = this.checkControl(rec, gen)
        if (ctrl) await ctrl
        const cached = rec.steps[name]
        if (cached) {
          const ev = cached.output as BufferedWorkflowEvent
          return {
            type: ev.type,
            payload: cloneValue(ev.payload) as T,
            timestamp: new Date(ev.timestampMs)
          }
        }
        const type = String(options.type)
        const bufferedIdx = rec.pendingEvents.findIndex((e) => e.type === type)
        let received: BufferedWorkflowEvent
        if (bufferedIdx >= 0) {
          received = rec.pendingEvents.splice(bufferedIdx, 1)[0]
        } else {
          const timeoutMs =
            options.timeout !== undefined ? parseWorkflowDurationMs(options.timeout, "ms") : 86_400_000
          rec.status = "waiting"
          this.persistRecord(rec)
          received = await new Promise<BufferedWorkflowEvent>((resolve, reject) => {
            let timer: any = null
            const waiter = {
              type,
              resolve: (ev: BufferedWorkflowEvent) => {
                if (timer) clearTimeout(timer)
                resolve(ev)
              },
              reject: (err: Error) => {
                if (timer) clearTimeout(timer)
                reject(err)
              }
            }
            rec.eventWaiters.push(waiter)
            if (timeoutMs > 0) {
              timer = setTimeout(() => {
                const idx = rec.eventWaiters.indexOf(waiter)
                if (idx >= 0) rec.eventWaiters.splice(idx, 1)
                reject(new Error(`waitForEvent('${name}', type='${type}') timed out after ${timeoutMs}ms`))
              }, timeoutMs)
            }
          })
          if (rec.terminated || rec.runGeneration !== gen) {
            throw new WorkflowTerminatedSignal()
          }
          rec.status = "running"
        }

        rec.steps[name] = { kind: "event", output: received, completedAtMs: Date.now() }
        this.persistRecord(rec)
        const cAfter = this.checkControl(rec, gen)
        if (cAfter) await cAfter
        return {
          type: received.type,
          payload: cloneValue(received.payload) as T,
          timestamp: new Date(received.timestampMs)
        }
      }
    }

    try {
      const instance = new resolved.ctor(ctx, resolved.env)
      if (typeof instance.run !== "function") {
        throw new Error(`Workflow class '${rec.className}' does not implement run(event, step)`)
      }
      const event: WorkflowEvent<unknown> = {
        payload: cloneValue(rec.params),
        timestamp: new Date(rec.createdAtMs),
        instanceId: rec.id
      }
      const out = await instance.run(event, step)
      if (rec.terminated || rec.runGeneration !== gen) return
      if (waitUntilPromises.length > 0) {
        await Promise.allSettled(waitUntilPromises)
      }
      rec.status = "complete"
      rec.output = cloneValue(out)
      this.persistRecord(rec)
      this.onEvent?.("workflow_complete", `workflow[${rec.workflowName}] complete ${rec.id}`, {
        workflowName: rec.workflowName,
        instanceId: rec.id
      })
    } catch (err: any) {
      if (err instanceof WorkflowTerminatedSignal || rec.terminated || rec.runGeneration !== gen) {
        return
      }
      rec.status = "errored"
      rec.error = {
        name: String(err?.name || "Error"),
        message: String(err?.message || String(err))
      }
      this.persistRecord(rec)
      this.onEvent?.("workflow_error", `workflow[${rec.workflowName}] errored ${rec.id}`, {
        workflowName: rec.workflowName,
        instanceId: rec.id,
        error: rec.error.message
      })
    }
  }

  public resumePending(): void {
    for (const rec of this.instances.values()) {
      if (rec.status === "queued" || rec.status === "running" || rec.status === "waiting") {
        this.startExecution(rec)
      }
    }
  }

  public listStats(): ReadonlyArray<WorkflowStats> {
    const byName = new Map<
      string,
      {
        total: number
        running: number
        waiting: number
        paused: number
        complete: number
        errored: number
        terminated: number
      }
    >()
    for (const rec of this.instances.values()) {
      let s = byName.get(rec.workflowName)
      if (!s) {
        s = { total: 0, running: 0, waiting: 0, paused: 0, complete: 0, errored: 0, terminated: 0 }
        byName.set(rec.workflowName, s)
      }
      s.total += 1
      if (rec.status === "running" || rec.status === "queued") s.running += 1
      else if (rec.status === "waiting") s.waiting += 1
      else if (rec.status === "paused" || rec.status === "waitingForPause") s.paused += 1
      else if (rec.status === "complete") s.complete += 1
      else if (rec.status === "errored") s.errored += 1
      else if (rec.status === "terminated") s.terminated += 1
    }
    return [...byName.entries()].map(([workflowName, s]) => ({ workflowName, ...s }))
  }

  public stop(): void {
    for (const rec of this.instances.values()) {
      this.abortWaiters(rec, new WorkflowTerminatedSignal())
    }
  }
}
