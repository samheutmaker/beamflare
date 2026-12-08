import type {
  DurableObjectId as BFId,
  DurableObjectNamespace as BFNamespace,
  DurableObjectState as BFState,
  WorkerHandler
} from "../../src/types"

declare global {
  type DurableObjectState = BFState
  type DurableObjectId = BFId
  type DurableObjectNamespace<T = any> = BFNamespace & { readonly __brand?: T }
  type ExportedHandler<E = any> = WorkerHandler<E>
  interface Env {
    MY_DURABLE_OBJECT: DurableObjectNamespace
  }
}
