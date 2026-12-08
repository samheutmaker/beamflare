import { serve } from "./index"

const port = Number(process.env.PORT || 8787)
const host = process.env.HOST || "127.0.0.1"
const dataDir = process.env.DATA_DIR || ":memory:"
const storageEngine = (process.env.STORAGE_ENGINE as "quepaxa" | "sqlite" | undefined) || "quepaxa"
const clusterPrefix = process.env.CLUSTER_PREFIX

serve({
  port,
  host,
  dataDir,
  storageEngine,
  cluster: clusterPrefix
    ? { strategy: "local_epmd", prefix: clusterPrefix, pollingIntervalMs: 100, advertiseHost: host }
    : { strategy: "none" }
})
