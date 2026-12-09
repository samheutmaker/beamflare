import { serve } from "./index"

const port = Number(process.env.PORT || 8787)
const host = process.env.HOST || "0.0.0.0"
const advertiseHost = process.env.ADVERTISE_HOST || (host === "0.0.0.0" ? "127.0.0.1" : host)
const dataDir = process.env.DATA_DIR || ":memory:"
const storageEngine = (process.env.STORAGE_ENGINE as "quepaxa" | "sqlite" | undefined) || "quepaxa"
const clusterStrategy = (process.env.CLUSTER_STRATEGY as "none" | "local_epmd" | "epmd" | "gossip" | "dns" | undefined)
const clusterPrefix = process.env.CLUSTER_PREFIX
const clusterHosts = process.env.CLUSTER_HOSTS
  ? process.env.CLUSTER_HOSTS.split(",").map((s) => s.trim()).filter(Boolean)
  : undefined

const effectiveStrategy =
  clusterStrategy ?? (clusterHosts && clusterHosts.length > 0 ? "epmd" : clusterPrefix ? "local_epmd" : "none")

serve({
  port,
  host,
  dataDir,
  storageEngine,
  apiToken: process.env.BEAMFLARE_API_TOKEN,
  cluster: {
    strategy: effectiveStrategy,
    prefix: clusterPrefix,
    hosts: clusterHosts,
    pollingIntervalMs: 150,
    advertiseHost
  }
})
