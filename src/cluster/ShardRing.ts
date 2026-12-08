import crypto from "node:crypto"

/**
 * Deterministic Rendezvous (Highest Random Weight) consistent-hash router.
 *
 * Every BEAM node in the cluster independently computes the exact same owner
 * node for `(bindingName, objectIdHex)` from the live node list with zero
 * coordination messages. When a node leaves or joins, only `1/N` objects move.
 */
export const ownerFor = (
  bindingName: string,
  objectIdHex: string,
  liveNodes: ReadonlyArray<string>
): string => {
  if (liveNodes.length === 0) {
    throw new Error("ShardRing.ownerFor requires at least one live node")
  }
  if (liveNodes.length === 1) {
    return liveNodes[0]
  }

  let bestNode = liveNodes[0]
  let bestScore = ""

  for (const node of liveNodes) {
    const score = crypto
      .createHash("sha256")
      .update(`${node}:${bindingName}:${objectIdHex}`)
      .digest("hex")
    if (score > bestScore || (score === bestScore && node < bestNode)) {
      bestScore = score
      bestNode = node
    }
  }

  return bestNode
}
