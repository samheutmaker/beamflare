/**
 * Prometheus text-exposition (`/metrics`) collector for Beamflare.
 *
 * Tracks per-script HTTP request totals & latency histogram buckets alongside
 * live BEAM cluster, Durable Object, and QuePaxa consensus metrics.
 */

const LATENCY_BUCKETS_MS = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000]

const escapeLabel = (v: string): string =>
  v.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n")

export interface PrometheusSnapshotInput {
  readonly node: string
  readonly liveNodes: number
  readonly deployedScripts: number
  readonly routes: number
  readonly schedules: number
  readonly activeObjects: number
  readonly objectsSpawned: number
  readonly remoteHops: number
  readonly quepaxa: {
    readonly committedSlot: number
    readonly phase0Count: number
    readonly phase2Count: number
  } | null
  readonly cache?: {
    readonly entries: number
    readonly bytes: number
    readonly hits: number
    readonly misses: number
  }
}

export class BeamflareMetrics {
  private readonly startedAt = Date.now()
  private readonly reqCounts = new Map<string, number>()
  private readonly histCounts = new Array<number>(LATENCY_BUCKETS_MS.length + 1).fill(0)
  private histSum = 0
  private histTotal = 0

  recordHttp(scriptName: string, method: string, status: number, durationMs: number): void {
    const statusClass = `${Math.floor(status / 100)}xx`
    const key = `${scriptName}\0${method}\0${statusClass}`
    this.reqCounts.set(key, (this.reqCounts.get(key) ?? 0) + 1)

    this.histSum += durationMs
    this.histTotal++
    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
      if (durationMs <= LATENCY_BUCKETS_MS[i]) {
        this.histCounts[i]++
      }
    }
    this.histCounts[LATENCY_BUCKETS_MS.length]++
  }

  renderPrometheus(snap: PrometheusSnapshotInput): string {
    const n = escapeLabel(snap.node)
    const lines: Array<string> = []

    lines.push("# HELP beamflare_http_requests_total Total Worker HTTP requests handled by this node.")
    lines.push("# TYPE beamflare_http_requests_total counter")
    for (const [key, count] of this.reqCounts.entries()) {
      const [script, method, statusClass] = key.split("\0")
      lines.push(
        `beamflare_http_requests_total{node="${n}",script="${escapeLabel(script)}",method="${escapeLabel(method)}",status_class="${statusClass}"} ${count}`
      )
    }

    lines.push("# HELP beamflare_http_request_duration_ms HTTP request duration in milliseconds.")
    lines.push("# TYPE beamflare_http_request_duration_ms histogram")
    for (let i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
      lines.push(`beamflare_http_request_duration_ms_bucket{node="${n}",le="${LATENCY_BUCKETS_MS[i]}"} ${this.histCounts[i]}`)
    }
    lines.push(`beamflare_http_request_duration_ms_bucket{node="${n}",le="+Inf"} ${this.histCounts[LATENCY_BUCKETS_MS.length]}`)
    lines.push(`beamflare_http_request_duration_ms_sum{node="${n}"} ${this.histSum}`)
    lines.push(`beamflare_http_request_duration_ms_count{node="${n}"} ${this.histTotal}`)

    lines.push("# HELP beamflare_cluster_nodes_live Number of live BEAM nodes in the cluster.")
    lines.push("# TYPE beamflare_cluster_nodes_live gauge")
    lines.push(`beamflare_cluster_nodes_live{node="${n}"} ${snap.liveNodes}`)

    lines.push("# HELP beamflare_deployed_scripts_total Number of deployed Worker scripts loaded on this node.")
    lines.push("# TYPE beamflare_deployed_scripts_total gauge")
    lines.push(`beamflare_deployed_scripts_total{node="${n}"} ${snap.deployedScripts}`)

    lines.push("# HELP beamflare_routes_total Number of active Host/path routes registered.")
    lines.push("# TYPE beamflare_routes_total gauge")
    lines.push(`beamflare_routes_total{node="${n}"} ${snap.routes}`)

    lines.push("# HELP beamflare_schedules_total Number of scripts with registered Cron triggers.")
    lines.push("# TYPE beamflare_schedules_total gauge")
    lines.push(`beamflare_schedules_total{node="${n}"} ${snap.schedules}`)

    lines.push("# HELP beamflare_durable_objects_active Currently active Durable Object GenServer actors on this node.")
    lines.push("# TYPE beamflare_durable_objects_active gauge")
    lines.push(`beamflare_durable_objects_active{node="${n}"} ${snap.activeObjects}`)

    lines.push("# HELP beamflare_durable_objects_spawned_total Total Durable Object actors spawned since boot.")
    lines.push("# TYPE beamflare_durable_objects_spawned_total counter")
    lines.push(`beamflare_durable_objects_spawned_total{node="${n}"} ${snap.objectsSpawned}`)

    lines.push("# HELP beamflare_remote_hops_total Total cross-node disterl Durable Object hops originated by this node.")
    lines.push("# TYPE beamflare_remote_hops_total counter")
    lines.push(`beamflare_remote_hops_total{node="${n}"} ${snap.remoteHops}`)

    if (snap.quepaxa) {
      lines.push("# HELP beamflare_quepaxa_committed_slot Highest committed QuePaxa consensus log slot.")
      lines.push("# TYPE beamflare_quepaxa_committed_slot gauge")
      lines.push(`beamflare_quepaxa_committed_slot{node="${n}"} ${snap.quepaxa.committedSlot}`)

      lines.push("# HELP beamflare_quepaxa_phase0_total Total QuePaxa 1-RTT fast-path decisions.")
      lines.push("# TYPE beamflare_quepaxa_phase0_total counter")
      lines.push(`beamflare_quepaxa_phase0_total{node="${n}"} ${snap.quepaxa.phase0Count}`)

      lines.push("# HELP beamflare_quepaxa_phase2_total Total QuePaxa 3-RTT slow-path decisions.")
      lines.push("# TYPE beamflare_quepaxa_phase2_total counter")
      lines.push(`beamflare_quepaxa_phase2_total{node="${n}"} ${snap.quepaxa.phase2Count}`)
    }

    if (snap.cache) {
      lines.push("# HELP beamflare_cache_entries Currently stored entries in the Cloudflare Cache API.")
      lines.push("# TYPE beamflare_cache_entries gauge")
      lines.push(`beamflare_cache_entries{node="${n}"} ${snap.cache.entries}`)

      lines.push("# HELP beamflare_cache_bytes Total bytes stored in the Cloudflare Cache API.")
      lines.push("# TYPE beamflare_cache_bytes gauge")
      lines.push(`beamflare_cache_bytes{node="${n}"} ${snap.cache.bytes}`)

      lines.push("# HELP beamflare_cache_hits_total Total Cloudflare Cache API hits.")
      lines.push("# TYPE beamflare_cache_hits_total counter")
      lines.push(`beamflare_cache_hits_total{node="${n}"} ${snap.cache.hits}`)

      lines.push("# HELP beamflare_cache_misses_total Total Cloudflare Cache API misses.")
      lines.push("# TYPE beamflare_cache_misses_total counter")
      lines.push(`beamflare_cache_misses_total{node="${n}"} ${snap.cache.misses}`)
    }

    lines.push("# HELP beamflare_process_uptime_seconds Node process uptime in seconds.")
    lines.push("# TYPE beamflare_process_uptime_seconds gauge")
    lines.push(`beamflare_process_uptime_seconds{node="${n}"} ${((Date.now() - this.startedAt) / 1000).toFixed(3)}`)

    return lines.join("\n") + "\n"
  }
}
