import fs from "node:fs"
import path from "node:path"
import { serve } from "../../src/index"
import worker, { MyDurableObject } from "./src/index"

// Read bindings directly from Cloudflare's upstream wrangler.json
const wrangler = JSON.parse(
  fs.readFileSync(path.join(path.dirname(new URL(import.meta.url).pathname), "wrangler.json"), "utf8")
)

const classes: Record<string, any> = { MyDurableObject }
const durableObjects = (wrangler.durable_objects?.bindings ?? []).map((b: any) => ({
  name: b.name,
  className: b.class_name,
  constructor: classes[b.class_name]
}))

serve({
  port: Number(process.env.PORT || 8787),
  host: process.env.HOST || "127.0.0.1",
  dataDir: process.env.DATA_DIR || ":memory:",
  worker,
  durableObjects
})
