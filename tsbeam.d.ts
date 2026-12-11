/**
 * TypeScript declarations for `tsbeam` — First-Class BEAM/OTP Standard Library.
 *
 * Copy or include this file in your TypeScript project (automatically scaffolded
 * by `tsbeam init`) for full type-checking and IntelliSense across `"tsbeam"` and
 * all `"tsbeam/*"` modules.
 */

declare module "tsbeam/gen_server" {
  /** Opaque BEAM process identifier. */
  export interface Pid {
    readonly __tsbeam_pid: unique symbol;
  }

  /** Opaque caller reference passed to `handleCall` and `GenServer.reply`. */
  export interface GenServerFrom {
    readonly __tsbeam_from: unique symbol;
  }

  /** Return values accepted by `GenServer.init`. */
  export type GenServerInitResult<State> =
    | { ok: State }
    | { stop: unknown }
    | { ignore: true }
    | State;

  /** Return values accepted by `GenServer.handleCall`. */
  export type GenServerCallResult<Reply, State> =
    | { reply: Reply; state: State }
    | [Reply, State]
    | { noreply: State }
    | { noreply: true; state: State }
    | { stop: unknown; reply: Reply; state: State }
    | { stop: unknown; state: State };

  /** Return values accepted by `GenServer.handleCast` and `GenServer.handleInfo`. */
  export type GenServerCastResult<State> =
    | { noreply: State }
    | { stop: unknown; state: State }
    | State;

  /** Return values accepted by `GenServer.codeChange` during hot code reload. */
  export type GenServerCodeChangeResult<State> = { ok: State } | State;

  /**
   * First-class OTP GenServer callback interface.
   *
   * Implement via a TypeScript class (`class Counter implements GenServer<State, Call, Cast>`)
   * or a plain object (`const Counter: GenServer<State, Call, Cast> = { ... }`).
   */
  export interface GenServer<
    State = any,
    Call = any,
    Cast = any,
    Info = any,
    Reply = any,
  > {
    init(arg: any): GenServerInitResult<State>;
    handleCall?(
      msg: Call,
      from: GenServerFrom,
      state: State,
    ): GenServerCallResult<Reply, State>;
    handleCast?(msg: Cast, state: State): GenServerCastResult<State>;
    handleInfo?(msg: Info, state: State): GenServerCastResult<State>;
    codeChange?(
      oldVsn: unknown,
      state: State,
      extra: unknown,
    ): GenServerCodeChangeResult<State>;
    terminate?(reason: unknown, state: State): void;
  }

  /** A GenServer implementation: class constructor, handler object, or factory function. */
  export type GenServerHandler<
    State = any,
    Call = any,
    Cast = any,
    Info = any,
    Reply = any,
  > =
    | (new () => GenServer<State, Call, Cast, Info, Reply>)
    | GenServer<State, Call, Cast, Info, Reply>
    | (() => GenServer<State, Call, Cast, Info, Reply>);

  /** Options for starting a GenServer. */
  export interface GenServerStartOptions {
    /** Register locally under this string name (converted to an Erlang atom internally). */
    name?: string;
    /** Register globally across the distributed BEAM cluster via OTP `global`. */
    global?: string;
    /** Startup timeout in milliseconds (default: 5000). */
    timeout?: number;
    /** Optional supervision child ID (used by `GenServer.childSpec`). */
    id?: string;
    /** Restart strategy for supervision (`"permanent" | "transient" | "temporary"`). */
    restart?: "permanent" | "transient" | "temporary";
    /** Shutdown timeout in milliseconds or `"brutal_kill"` / `"infinity"`. */
    shutdown?: number | "brutal_kill" | "infinity";
  }

  /** Target address for `GenServer.call`, `GenServer.cast`, and `GenServer.stop`. */
  export type GenServerTarget<Call = any, Cast = any> =
    | GenServerRef<Call, Cast>
    | Pid
    | string
    | { name: string; node?: string }
    | { global: string };

  /** Live reference to a running OTP GenServer. */
  export interface GenServerRef<Call = any, Cast = any> {
    readonly pid: Pid;
    readonly name: string | null;
    call<Reply = any>(msg: Call, timeoutMs?: number): Reply;
    cast(msg: Cast): void;
    stop(reason?: string, timeoutMs?: number): void;
    alive(): boolean;
  }

  /** OTP Supervisor child specification object. */
  export interface ChildSpec {
    id: string;
    start: (...args: any[]) => any;
    restart?: "permanent" | "transient" | "temporary";
    shutdown?: number | "brutal_kill" | "infinity";
    type?: "worker" | "supervisor";
  }

  export interface GenServerModule {
    startLink<State = any, Call = any, Cast = any, Info = any, Reply = any>(
      handler: GenServerHandler<State, Call, Cast, Info, Reply>,
      initArg?: any,
      opts?: GenServerStartOptions,
    ): GenServerRef<Call, Cast>;

    start<State = any, Call = any, Cast = any, Info = any, Reply = any>(
      handler: GenServerHandler<State, Call, Cast, Info, Reply>,
      initArg?: any,
      opts?: GenServerStartOptions,
    ): GenServerRef<Call, Cast>;

    call<Reply = any, Call = any>(
      target: GenServerTarget<Call, any>,
      msg: Call,
      timeoutMs?: number,
    ): Reply;

    cast<Cast = any>(target: GenServerTarget<any, Cast>, msg: Cast): void;

    stop(
      target: GenServerTarget<any, any>,
      reason?: string,
      timeoutMs?: number,
    ): void;

    whereis<Call = any, Cast = any>(
      nameOrGlobal: string | { name: string; node?: string } | { global: string },
    ): GenServerRef<Call, Cast> | null;

    reply(from: GenServerFrom, value: unknown): void;

    childSpec<State = any, Call = any, Cast = any, Info = any, Reply = any>(
      handler: GenServerHandler<State, Call, Cast, Info, Reply>,
      initArg?: any,
      opts?: GenServerStartOptions,
    ): ChildSpec;
  }

  export const GenServer: GenServerModule;
  export default GenServer;
}

declare module "tsbeam/supervisor" {
  import type { ChildSpec, Pid } from "tsbeam/gen_server";

  export type SupervisorStrategy =
    | "one_for_one"
    | "one_for_all"
    | "rest_for_one";

  export interface SupervisorOptions {
    strategy?: SupervisorStrategy;
    maxRestarts?: number;
    maxSeconds?: number;
    name?: string;
    children: ChildSpec[];
  }

  export interface SupervisorChildInfo {
    id: string;
    pid: Pid | null;
    type: "worker" | "supervisor";
    restart: string;
  }

  export interface SupervisorCounts {
    specs: number;
    active: number;
    supervisors: number;
    workers: number;
  }

  export interface SupervisorRef {
    readonly pid: Pid;
    readonly name: string | null;
    whichChildren(): SupervisorChildInfo[];
    countChildren(): SupervisorCounts;
    restartChild(id: string): Pid;
    terminateChild(id: string): void;
    deleteChild(id: string): void;
    stop(reason?: string): void;
    alive(): boolean;
  }

  export interface DynamicSupervisorOptions {
    name?: string;
    maxRestarts?: number;
    maxSeconds?: number;
    maxChildren?: number | "infinity";
  }

  export interface DynamicSupervisorRef {
    readonly pid: Pid;
    readonly name: string | null;
    startChild(childSpec: ChildSpec): Pid;
    terminateChild(pid: Pid): void;
    whichChildren(): SupervisorChildInfo[];
    countChildren(): SupervisorCounts;
    stop(reason?: string): void;
    alive(): boolean;
  }

  export interface SupervisorModule {
    startLink(opts: SupervisorOptions): SupervisorRef;
    start(opts: SupervisorOptions): SupervisorRef;
    childSpec(opts: SupervisorOptions & { id?: string }): ChildSpec;
  }

  export interface DynamicSupervisorModule {
    startLink(opts?: DynamicSupervisorOptions): DynamicSupervisorRef;
    start(opts?: DynamicSupervisorOptions): DynamicSupervisorRef;
    childSpec(opts?: DynamicSupervisorOptions & { id?: string }): ChildSpec;
  }

  export const Supervisor: SupervisorModule;
  export const DynamicSupervisor: DynamicSupervisorModule;
  export default Supervisor;
}

declare module "tsbeam/agent" {
  import type { ChildSpec, Pid } from "tsbeam/gen_server";

  export interface AgentOptions {
    name?: string;
    global?: string;
    id?: string;
    restart?: "permanent" | "transient" | "temporary";
  }

  export interface AgentRef<T = any> {
    readonly pid: Pid;
    readonly name: string | null;
    get<R = T>(fn: (state: T) => R, timeoutMs?: number): R;
    update(fn: (state: T) => T, timeoutMs?: number): void;
    getAndUpdate<R>(fn: (state: T) => [R, T] | { value: R; state: T }, timeoutMs?: number): R;
    cast(fn: (state: T) => T): void;
    stop(reason?: string): void;
    alive(): boolean;
  }

  export interface AgentModule {
    startLink<T>(initFn: () => T, opts?: AgentOptions): AgentRef<T>;
    start<T>(initFn: () => T, opts?: AgentOptions): AgentRef<T>;
    childSpec<T>(initFn: () => T, opts?: AgentOptions): ChildSpec;
    get<T, R = T>(agent: AgentRef<T> | string, fn: (state: T) => R, timeoutMs?: number): R;
    update<T>(agent: AgentRef<T> | string, fn: (state: T) => T, timeoutMs?: number): void;
    getAndUpdate<T, R>(
      agent: AgentRef<T> | string,
      fn: (state: T) => [R, T] | { value: R; state: T },
      timeoutMs?: number,
    ): R;
    stop(agent: AgentRef<any> | string, reason?: string): void;
  }

  export const Agent: AgentModule;
  export default Agent;
}

declare module "tsbeam/task" {
  import type { Pid } from "tsbeam/gen_server";

  export interface TaskRef<T = any> {
    readonly pid: Pid;
    await(timeoutMs?: number): T;
    yield(timeoutMs?: number): { ok: T } | { exit: unknown } | null;
    shutdown(timeoutMs?: number): { ok: T } | { exit: unknown } | null;
  }

  export interface AsyncStreamOptions {
    maxConcurrency?: number;
    timeout?: number;
    ordered?: boolean;
  }

  export interface TaskModule {
    async<T>(fn: () => T): TaskRef<T>;
    start(fn: () => void): Pid;
    startLink(fn: () => void): Pid;
    await<T>(task: TaskRef<T>, timeoutMs?: number): T;
    awaitMany<T>(tasks: TaskRef<T>[], timeoutMs?: number): T[];
    yield<T>(task: TaskRef<T>, timeoutMs?: number): { ok: T } | { exit: unknown } | null;
    shutdown<T>(task: TaskRef<T>, timeoutMs?: number): { ok: T } | { exit: unknown } | null;
    asyncStream<T, R>(
      items: Iterable<T> | T[],
      fn: (item: T) => R,
      opts?: AsyncStreamOptions,
    ): R[];
  }

  export const Task: TaskModule;
  export default Task;
}

declare module "tsbeam/ets" {
  export type EtsTableType = "set" | "ordered_set" | "bag" | "duplicate_bag";
  export type EtsAccess = "public" | "protected" | "private";

  export interface EtsOptions {
    name?: string;
    type?: EtsTableType;
    access?: EtsAccess;
    readConcurrency?: boolean;
    writeConcurrency?: boolean | "auto";
  }

  export interface EtsTable<K = any, V = any> {
    readonly name: string | null;
    readonly size: number;
    get(key: K): V | undefined;
    set(key: K, value: V): void;
    put(key: K, value: V): void;
    has(key: K): boolean;
    delete(key: K): boolean;
    entries(): [K, V][];
    keys(): K[];
    values(): V[];
    clear(): void;
    drop(): void;
    updateCounter(key: K, incr: number, defaultVal?: number): number;
  }

  export interface EtsModule {
    new<K = any, V = any>(opts?: EtsOptions): EtsTable<K, V>;
    create<K = any, V = any>(opts?: EtsOptions): EtsTable<K, V>;
    open<K = any, V = any>(name: string): EtsTable<K, V> | null;
  }

  export const ETS: EtsModule;
  export default ETS;
}

declare module "tsbeam/registry" {
  import type { ChildSpec, Pid } from "tsbeam/gen_server";

  export interface RegistryOptions {
    name: string;
    keys?: "unique" | "duplicate";
    id?: string;
  }

  export interface RegistryEntry<V = any> {
    pid: Pid;
    value: V;
  }

  export interface RegistryRef<K = any, V = any> {
    readonly pid: Pid;
    readonly name: string;
    register(key: K, value?: V): void;
    unregister(key: K): void;
    lookup(key: K): RegistryEntry<V>[];
    keys(pid?: Pid): K[];
    dispatch(key: K, fn: (entries: RegistryEntry<V>[]) => void): void;
    count(): number;
    stop(): void;
  }

  export interface RegistryModule {
    startLink<K = any, V = any>(opts: RegistryOptions): RegistryRef<K, V>;
    childSpec(opts: RegistryOptions): ChildSpec;
    register<K = any, V = any>(name: string, key: K, value?: V): void;
    unregister<K = any>(name: string, key: K): void;
    lookup<K = any, V = any>(name: string, key: K): RegistryEntry<V>[];
    dispatch<K = any, V = any>(
      name: string,
      key: K,
      fn: (entries: RegistryEntry<V>[]) => void,
    ): void;
  }

  export const Registry: RegistryModule;
  export default Registry;
}

declare module "tsbeam/process" {
  import type { GenServerRef, Pid } from "tsbeam/gen_server";

  export interface MonitorRef {
    readonly __tsbeam_monitor_ref: unique symbol;
  }

  export type ProcessTarget =
    | Pid
    | GenServerRef<any, any>
    | string
    | { name: string; node?: string };

  export interface ProcessModule {
    self(): Pid;
    spawn(fn: () => void): Pid;
    spawnLink(fn: () => void): Pid;
    send(target: ProcessTarget, msg: unknown): void;
    receive<T = any>(timeoutMs?: number): T | undefined;
    monitor(pid: Pid | GenServerRef<any, any>): MonitorRef;
    demonitor(ref: MonitorRef): void;
    link(pid: Pid | GenServerRef<any, any>): void;
    unlink(pid: Pid | GenServerRef<any, any>): void;
    register(name: string, pid?: Pid): void;
    unregister(name: string): void;
    whereis(name: string): Pid | null;
    alive(pid: Pid | GenServerRef<any, any>): boolean;
    exit(pid: Pid | GenServerRef<any, any>, reason?: string): void;
    sleep(ms: number): void;
    flag(flag: string, value: unknown): unknown;
    info(pid?: Pid): Record<string, unknown> | null;
  }

  export const Process: ProcessModule;
  export default Process;
}

declare module "tsbeam/cluster" {
  import type { ChildSpec, GenServerRef, Pid } from "tsbeam/gen_server";

  export interface EpmdStrategyOptions {
    hosts: string[];
    pollingInterval?: number;
  }

  export interface LocalEpmdStrategyOptions {
    prefix?: string;
    pollingInterval?: number;
  }

  export interface GossipStrategyOptions {
    port?: number;
    multicastAddr?: string;
    secret?: string;
    broadcastOnly?: boolean;
    pollingInterval?: number;
  }

  export interface DnsStrategyOptions {
    query: string;
    nodeBasename: string;
    pollingInterval?: number;
  }

  export interface ClusterStrategyConfig {
    readonly strategy: "epmd" | "local_epmd" | "gossip" | "dns";
    readonly config: Record<string, unknown>;
  }

  export interface ClusterStartOptions {
    topologies: Record<string, ClusterStrategyConfig>;
    name?: string;
    id?: string;
  }

  export interface ClusterRef {
    readonly pid: Pid;
    readonly name: string | null;
    stop(): void;
    alive(): boolean;
  }

  export interface ClusterStrategyFactory {
    Epmd(opts: EpmdStrategyOptions): ClusterStrategyConfig;
    LocalEpmd(opts?: LocalEpmdStrategyOptions): ClusterStrategyConfig;
    Gossip(opts?: GossipStrategyOptions): ClusterStrategyConfig;
    Dns(opts: DnsStrategyOptions): ClusterStrategyConfig;
  }

  export interface ClusterModule {
    readonly Strategy: ClusterStrategyFactory;
    startLink(opts: ClusterStartOptions): ClusterRef;
    childSpec(opts: ClusterStartOptions): ChildSpec;
    self(): string;
    nodes(): string[];
    isDistributed(): boolean;
    connect(nodeName: string): boolean;
    disconnect(nodeName: string): boolean;
    onNodeUp(cb: (nodeName: string) => void): () => void;
    onNodeDown(cb: (nodeName: string) => void): () => void;
    callGlobal<Reply = any>(name: string, msg: unknown, timeoutMs?: number): Reply;
    castGlobal(name: string, msg: unknown): void;
    pgJoin(group: string, pidOrRef?: Pid | GenServerRef<any, any>): void;
    pgLeave(group: string, pidOrRef?: Pid | GenServerRef<any, any>): void;
    pgMembers(group: string): Pid[];
    pgLocalMembers(group: string): Pid[];
    pgBroadcast(group: string, msg: unknown): void;
    rpc<R = any>(node: string, mod: string, fun: string, args?: unknown[]): R;
  }

  export const Cluster: ClusterModule;
  export default Cluster;
}

declare module "tsbeam/hot_reload" {
  export interface HotReloadUpgradeOptions {
    oldVsn?: unknown;
    extra?: unknown;
    file?: string;
  }

  export interface HotReloadResult {
    upgradedModules: string[];
    upgradedServers: number;
  }

  export interface HotReloadModule {
    upgradeModule(
      modName: string,
      beamBytes: Uint8Array | Buffer,
      opts?: HotReloadUpgradeOptions,
    ): HotReloadResult;
    upgradeFromDir(dirPath: string, opts?: HotReloadUpgradeOptions): HotReloadResult;
  }

  export const HotReload: HotReloadModule;
  export default HotReload;
}

declare module "sunbeam" {
  export {
    GenServer,
    type Pid,
    type GenServerFrom,
    type GenServerInitResult,
    type GenServerCallResult,
    type GenServerCastResult,
    type GenServerCodeChangeResult,
    type GenServerHandler,
    type GenServerStartOptions,
    type GenServerTarget,
    type GenServerRef,
    type ChildSpec,
    type GenServerModule,
  } from "tsbeam/gen_server";

  export {
    Supervisor,
    DynamicSupervisor,
    type SupervisorStrategy,
    type SupervisorOptions,
    type SupervisorChildInfo,
    type SupervisorCounts,
    type SupervisorRef,
    type DynamicSupervisorOptions,
    type DynamicSupervisorRef,
    type SupervisorModule,
    type DynamicSupervisorModule,
  } from "tsbeam/supervisor";

  export {
    Agent,
    type AgentOptions,
    type AgentRef,
    type AgentModule,
  } from "tsbeam/agent";

  export {
    Task,
    type TaskRef,
    type AsyncStreamOptions,
    type TaskModule,
  } from "tsbeam/task";

  export {
    ETS,
    type EtsTableType,
    type EtsAccess,
    type EtsOptions,
    type EtsTable,
    type EtsModule,
  } from "tsbeam/ets";

  export {
    Registry,
    type RegistryOptions,
    type RegistryEntry,
    type RegistryRef,
    type RegistryModule,
  } from "tsbeam/registry";

  export {
    Process,
    type MonitorRef,
    type ProcessTarget,
    type ProcessModule,
  } from "tsbeam/process";

  export {
    Cluster,
    type EpmdStrategyOptions,
    type LocalEpmdStrategyOptions,
    type GossipStrategyOptions,
    type DnsStrategyOptions,
    type ClusterStrategyConfig,
    type ClusterStartOptions,
    type ClusterRef,
    type ClusterStrategyFactory,
    type ClusterModule,
  } from "tsbeam/cluster";

  export {
    HotReload,
    type HotReloadUpgradeOptions,
    type HotReloadResult,
    type HotReloadModule,
  } from "tsbeam/hot_reload";
}
