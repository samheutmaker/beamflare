import { serve } from "../../src/index"
// @ts-expect-error — upstream Cloudflare JS module (cloudflare/workers-chat-demo)
import worker, { ChatRoom, RateLimiter } from "./src/chat.mjs"

const port = Number(process.env.PORT || 8788)
const host = process.env.HOST || "127.0.0.1"
const clusterPrefix = process.env.CLUSTER_PREFIX

serve({
  port,
  host,
  dataDir: process.env.DATA_DIR || ":memory:",
  worker,
  durableObjects: [
    { name: "rooms", className: "ChatRoom", constructor: ChatRoom },
    { name: "limiters", className: "RateLimiter", constructor: RateLimiter }
  ],
  cluster: clusterPrefix
    ? { strategy: "local_epmd", prefix: clusterPrefix, pollingIntervalMs: 100 }
    : { strategy: "none" }
})
