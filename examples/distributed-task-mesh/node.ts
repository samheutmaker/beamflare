import { serve } from "../../src/index"
// @ts-expect-error — upstream Cloudflare JS module (cloudflare/workers-chat-demo)
import { ChatRoom, RateLimiter } from "../cloudflare-chat-demo/src/chat.mjs"
import meshWorker, { DistributedCounter, TaskQueueObject } from "./worker"

const port = Number(process.env.PORT || 8781)
const host = process.env.HOST || "127.0.0.1"
const dataDir = process.env.DATA_DIR || ":memory:"
const storageEngine = (process.env.STORAGE_ENGINE as "quepaxa" | "sqlite" | undefined) || "quepaxa"
const clusterPrefix = process.env.CLUSTER_PREFIX || "bf_"

serve({
  port,
  host,
  dataDir,
  storageEngine,
  worker: meshWorker,
  durableObjects: [
    { name: "COUNTERS", className: "DistributedCounter", constructor: DistributedCounter },
    { name: "TASKS", className: "TaskQueueObject", constructor: TaskQueueObject },
    { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
    { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
  ],
  cluster: {
    strategy: "local_epmd",
    prefix: clusterPrefix,
    pollingIntervalMs: 80,
    advertiseHost: host
  }
})
