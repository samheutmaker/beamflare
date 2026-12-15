export interface SqlStorageCursor<T = Record<string, unknown>> extends Iterable<T> {
  readonly columnNames: ReadonlyArray<string>
  readonly rowsRead: number
  readonly rowsWritten: number
  toArray(): Array<T>
  one(): T
  raw<U extends ReadonlyArray<unknown> = ReadonlyArray<unknown>>(): IterableIterator<U>
  next(): IteratorResult<T, void>
  [Symbol.iterator](): IterableIterator<T>
}

export interface SqlStorage {
  exec<T = Record<string, unknown>>(query: string, ...bindings: ReadonlyArray<unknown>): SqlStorageCursor<T>
  readonly databaseSize: number
}

export interface DurableObjectListOptions {
  readonly start?: string
  readonly startAfter?: string
  readonly end?: string
  readonly prefix?: string
  readonly reverse?: boolean
  readonly limit?: number
}

export interface DurableObjectTransaction extends DurableObjectStorage {
  rollback(): void
}

export interface SyncKvStorage {
  get<T = unknown>(key: string): T | undefined
  put<T = unknown>(key: string, value: T): void
  delete(key: string): boolean
  list<T = unknown>(options?: DurableObjectListOptions): Iterable<[string, T]>
}

export interface DurableObjectStorage {
  readonly sql: SqlStorage
  readonly kv: SyncKvStorage
  get<T = unknown>(key: string): Promise<T | undefined>
  get<T = unknown>(keys: ReadonlyArray<string>): Promise<Map<string, T>>
  put<T = unknown>(key: string, value: T): Promise<void>
  put<T = unknown>(entries: Record<string, T>): Promise<void>
  delete(key: string): Promise<boolean>
  delete(keys: ReadonlyArray<string>): Promise<number>
  deleteAll(): Promise<void>
  list<T = unknown>(options?: DurableObjectListOptions): Promise<Map<string, T>>
  transaction<T>(closure: (txn: DurableObjectTransaction) => Promise<T>): Promise<T>
  transactionSync<T>(closure: () => T): T
  getAlarm(): Promise<number | null>
  setAlarm(scheduledTime: number | Date): Promise<void>
  deleteAlarm(): Promise<void>
  sync(): Promise<void>
}

export interface CFWebSocket {
  readonly readyState: number
  accept(): void
  send(message: string | ArrayBuffer | Uint8Array): void
  close(code?: number, reason?: string): void
  addEventListener(type: string, listener: (event: any) => void): void
  removeEventListener(type: string, listener: (event: any) => void): void
  serializeAttachment(attachment: unknown): void
  deserializeAttachment(): any
}

export interface DurableObjectId {
  readonly name?: string
  toString(): string
  equals(other: DurableObjectId): boolean
}

export interface DurableObjectState {
  readonly id: DurableObjectId
  readonly storage: DurableObjectStorage
  waitUntil(promise: Promise<unknown>): void
  blockConcurrencyWhile<T>(callback: () => Promise<T>): Promise<T>
  acceptWebSocket(ws: CFWebSocket, tags?: ReadonlyArray<string>): void
  getWebSockets(tag?: string): Array<CFWebSocket>
  getTags(ws: CFWebSocket): Array<string>
  setWebSocketAutoResponse?(pair?: { readonly request: string; readonly response: string } | null): void
  getWebSocketAutoResponse?(): { readonly request: string; readonly response: string } | null
  getWebSocketAutoResponseTimestamp?(ws: CFWebSocket): Date | null
  setHibernatableWebSocketEventTimeout?(ms?: number | null): void
  getHibernatableWebSocketEventTimeout?(): number | null
}

export interface DurableObjectStub {
  readonly id: DurableObjectId
  readonly name?: string
  fetch(requestOrUrl: Request | URL | string, init?: RequestInit): Promise<Response>
  [method: string]: any
}

export interface DurableObjectNamespace {
  newUniqueId(options?: { readonly jurisdiction?: string }): DurableObjectId
  idFromName(name: string): DurableObjectId
  idFromString(hexId: string): DurableObjectId
  get(id: DurableObjectId): DurableObjectStub
  getByName(name: string): DurableObjectStub
}

export interface DurableObjectInstance {
  fetch?(request: Request): Response | Promise<Response>
  alarm?(): void | Promise<void>
  webSocketMessage?(ws: CFWebSocket, message: string | ArrayBuffer): void | Promise<void>
  webSocketClose?(ws: CFWebSocket, code: number, reason: string, wasClean: boolean): void | Promise<void>
  webSocketError?(ws: CFWebSocket, error: unknown): void | Promise<void>
  [method: string]: any
}

export type DurableObjectConstructor<Env = any> = new (
  ctx: DurableObjectState,
  env: Env
) => DurableObjectInstance

export interface ExecutionContext {
  waitUntil(promise: Promise<unknown>): void
  passThroughOnException(): void
}

export interface WorkerHandler<Env = any> {
  fetch(request: Request, env: Env, ctx: ExecutionContext): Response | Promise<Response>
  scheduled?(controller: { readonly cron: string; readonly scheduledTime: number }, env: Env, ctx: ExecutionContext): void | Promise<void>
}

export interface DurableObjectBindingConfig {
  /** Property name on `env` (e.g. "MY_DURABLE_OBJECT" or "rooms") */
  readonly name: string
  /** Class name exported by the worker module (e.g. "MyDurableObject" or "ChatRoom") */
  readonly className: string
  /** Durable Object class constructor */
  readonly constructor: DurableObjectConstructor<any>
}

export interface BeamflareConfig {
  /** HTTP/WebSocket listen port (default: 8787) */
  readonly port?: number
  /** HTTP/WebSocket bind host (default: "127.0.0.1") */
  readonly host?: string
  /** Directory for per-DO SQLite databases or per-node DETS consensus logs (or ":memory:") */
  readonly dataDir?: string
  /**
   * Storage backend:
   * - `"quepaxa"`: ETS ordered_set + per-node local `otp:dets` consensus log replicated
   *   across BEAM nodes via Cloudflare's QuePaxa consensus algorithm (zero shared disk!).
   * - `"sqlite"`: Per-DO embedded SQLite file via `node:sqlite`.
   */
  readonly storageEngine?: "quepaxa" | "sqlite"
  /** Worker default export `{ fetch(req, env, ctx) }` (optional — can be deployed live via `wrangler deploy`) */
  readonly worker?: WorkerHandler<any>
  /** Registered Durable Object bindings (optional — can be deployed live via `wrangler deploy`) */
  readonly durableObjects?: ReadonlyArray<DurableObjectBindingConfig>
  /** Optional bearer token required for `/client/v4/*` (`wrangler deploy` / `wrangler tail`). Also reads `BEAMFLARE_API_TOKEN`. */
  readonly apiToken?: string
  /** Max HTTP request body size in bytes (default: 32 MiB) */
  readonly maxBodyBytes?: number
  /** Extra plain env bindings (vars, secrets, etc.) */
  readonly vars?: Record<string, unknown>
  /** Cluster topology configuration for multi-node networking */
  readonly cluster?: {
    readonly strategy: "none" | "local_epmd" | "epmd" | "gossip" | "dns"
    readonly prefix?: string
    readonly hosts?: ReadonlyArray<string>
    readonly pollingIntervalMs?: number
    readonly advertiseHost?: string
  }
}

export interface SerializedRequest {
  readonly url: string
  readonly method: string
  readonly headers: ReadonlyArray<readonly [string, string]>
  readonly bodyBase64: string | null
}

export interface SerializedResponse {
  readonly status: number
  readonly statusText: string
  readonly headers: ReadonlyArray<readonly [string, string]>
  readonly bodyBase64: string
}

export interface IncomingRequestCfBotManagement {
  readonly score: number
  readonly verifiedBot: boolean
  readonly corporateProxy: boolean
  readonly staticResource: boolean
}

export interface IncomingRequestCfProperties {
  readonly colo: string
  readonly country: string
  readonly city: string
  readonly region: string
  readonly regionCode: string
  readonly continent: string
  readonly timezone: string
  readonly asn: number
  readonly asOrganization: string
  readonly httpProtocol: string
  readonly tlsVersion: string
  readonly tlsCipher: string
  readonly clientTcpRtt: number
  readonly edgeRequestKeepAliveStatus: number
  readonly latitude: string
  readonly longitude: string
  readonly postalCode: string
  readonly hostMetadata: Readonly<Record<string, unknown>>
  readonly botManagement: IncomingRequestCfBotManagement
  readonly [key: string]: unknown
}
