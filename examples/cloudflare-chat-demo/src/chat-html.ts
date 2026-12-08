import fs from "node:fs"
import path from "node:path"

const htmlPath = path.join(path.dirname(new URL(import.meta.url).pathname), "chat.html")
const HTML = fs.readFileSync(htmlPath, "utf8")
export default HTML
