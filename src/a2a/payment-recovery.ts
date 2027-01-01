import { type AuthorizedRequest, releasePayment, releasePaymentAfterFailure } from '../dispatch'
import { errorText } from '../error-text'
import {
  deserializePaymentOperation,
  serializePaymentOperation,
  type SerializedPaymentOperation,
} from '../payment-recovery'
import { recoverPayment } from '../payment-recovery-worker'
import type { SandboxUsageReceipt } from '../types'
import type { A2AContext } from './context'
import { TASK_EXECUTION_RECOVERY_METADATA_KEY } from './execution-fence'
import {
  clearTaskMetadata,
  isTaskLease,
  isText,
  newTaskLease,
  withTaskMetadata,
} from './task-metadata'
import {
  compareAndSetTask,
  failTask,
  persistTaskIfCurrent,
  retainForRecovery,
  type RecoverableStep,
  type TaskStateStore,
} from './task-state'
import type { Task } from './types'

const PAYMENT_RELEASE_METADATA_KEY = 'gatewayPaymentRelease'
const PAYMENT_RECOVERY_METADATA_KEY = 'gatewayPaymentRecovery'

interface TaskPaymentRecoveryMarker {
  version: 1
  id: string
}

interface PaymentReleaseRecord extends RecoverableStep {
  version: 1
  agentSlug: string
  requestId: string
  operationId: string
  paymentOperation: SerializedPaymentOperation
  reason: string
}

export async function attachPaymentRecoveryMarker(
  taskStore: TaskStateStore,
  task: Task,
  recoveryId: string | undefined,
): Promise<Task> {
  if (!recoveryId) return task
  const existing = readPaymentRecoveryMarker(task)
  if (existing) {
    if (existing.id !== recoveryId) {
      throw new Error('A2A task already has a different payment recovery identity')
    }
    return task
  }
  const next = withPaymentRecoveryMarker(task, recoveryId)
  if (await compareAndSetTask(taskStore, task, next)) return next
  throw new Error('A2A task changed while payment recovery was attached')
}

/** Attach only as a retention marker. The returned task must never execute. */
export async function retainPaymentRecoveryMarker(
  taskStore: TaskStateStore,
  task: Task,
  recoveryId: string | undefined,
): Promise<Task> {
  if (!recoveryId) return task
  let current = await taskStore.get(task.id) ?? task
  for (let attempt = 0; attempt < 16; attempt += 1) {
    const existing = readPaymentRecoveryMarker(current)
    if (existing) {
      if (existing.id !== recoveryId) {
        throw new Error('A2A task already has a different payment recovery identity')
      }
      return current
    }
    const next = withPaymentRecoveryMarker(current, recoveryId)
    if (await compareAndSetTask(taskStore, current, next)) return next
    const latest = await taskStore.get(task.id)
    if (!latest) throw new Error('A2A task disappeared while payment recovery was retained')
    current = latest
  }
  throw new Error('A2A task changed too many times while payment recovery was retained')
}

export function preservePaymentRecoveryMarker(base: Task, source: Task): Task {
  const marker = readPaymentRecoveryMarker(source)
  return marker ? withPaymentRecoveryMarker(base, marker.id) : base
}

export function readPaymentRecoveryMarker(task: Task): TaskPaymentRecoveryMarker | undefined {
  const raw = task.metadata?.[PAYMENT_RECOVERY_METADATA_KEY]
  if (!raw || typeof raw !== 'object') return undefined
  const marker = raw as Partial<TaskPaymentRecoveryMarker>
  return marker.version === 1 && isText(marker.id) ? marker as TaskPaymentRecoveryMarker : undefined
}

export function clearPaymentRecoveryMarker(task: Task): Task {
  return clearTaskMetadata(task, PAYMENT_RECOVERY_METADATA_KEY)
}

export function hasPaymentReleaseRecovery(task: Task): boolean {
  return task.metadata?.[PAYMENT_RELEASE_METADATA_KEY] !== undefined
}

export async function releaseTaskPayment(
  authz: AuthorizedRequest,
  task: Task,
  ctx: A2AContext,
  reason: string,
  workObserved: boolean,
  usage?: SandboxUsageReceipt,
): Promise<Task> {
  const { config, taskStore } = ctx
  if (
    !workObserved &&
    !authz.paymentRecoveryId &&
    authz.paymentOperation &&
    config.x402.paymentOperations
  ) {
    let marked: Task
    try {
      marked = await beginPaymentReleaseRecovery(taskStore, task, {
        version: 1,
        lease: newTaskLease(),
        agentSlug: authz.agent.slug,
        requestId: authz.requestId,
        operationId: authz.paymentOperation.operationId,
        paymentOperation: serializePaymentOperation({ ...authz.paymentOperation, state: 'releasing' }),
        reason,
      })
    } catch (error) {
      console.error(`[a2a] failed to persist payment release recovery for ${authz.requestId}:`, errorText(error))
      return await taskStore.get(task.id) ?? task
    }
    const record = readPaymentReleaseRecord(marked)
    if (!record) return marked
    try {
      await releasePayment(authz, config, reason)
    } catch (releaseError) {
      const retained = await retainPaymentRelease(taskStore, task.id, record.lease.id, releaseError)
      console.error(`[a2a] payment release retained for ${authz.requestId}:`, errorText(releaseError))
      return retained ?? marked
    }
    const current = await taskStore.get(marked.id) ?? marked
    if (readPaymentReleaseRecord(current)?.lease.id !== record.lease.id) return current
    return persistTaskIfCurrent(taskStore, current, clearPaymentRecoveryMarker(clearPaymentReleaseRecord(current)))
  }

  try {
    await releasePaymentAfterFailure(authz, config, reason, workObserved, usage)
  } catch (releaseError) {
    console.error(`[a2a] payment release failed for ${authz.requestId}:`, errorText(releaseError))
  }
  return clearReconciledPaymentRecoveryMarker(await taskStore.get(task.id) ?? task, ctx)
}

async function beginPaymentReleaseRecovery(
  taskStore: TaskStateStore,
  task: Task,
  record: PaymentReleaseRecord,
): Promise<Task> {
  for (let attempt = 0; attempt < 8; attempt += 1) {
    const current = await taskStore.get(task.id) ?? task
    const existing = readPaymentReleaseRecord(current)
    if (existing) {
      if (existing.operationId !== record.operationId) {
        throw new Error('A2A task already has a different payment release recovery')
      }
      return current
    }
    const next = withTaskMetadata(current, PAYMENT_RELEASE_METADATA_KEY, record)
    if (await compareAndSetTask(taskStore, current, next)) return next
  }
  throw new Error('A2A task changed before payment release recovery was stored')
}

export async function recoverPaymentReleaseIfNeeded(task: Task, ctx: A2AContext): Promise<Task> {
  if (!hasPaymentReleaseRecovery(task)) return task
  const { config, taskStore } = ctx
  const record = readPaymentReleaseRecord(task)
  if (!record) {
    return failTask(ctx, task, clearPaymentReleaseRecord(task), 'gatewayPaymentReleaseRecovery', {
      error: 'A2A payment release recovery record is missing',
    })
  }
  if (record.lease.expiresAt > Date.now()) return task

  const renewed: PaymentReleaseRecord = { ...record, lease: newTaskLease() }
  const leasedTask = withTaskMetadata(task, PAYMENT_RELEASE_METADATA_KEY, renewed)
  if (!await compareAndSetTask(taskStore, task, leasedTask)) return await taskStore.get(task.id) ?? task

  try {
    if (!config.x402.paymentOperations) {
      throw new Error('A2A payment release recovery is not configured')
    }
    const operation = deserializePaymentOperation(renewed.paymentOperation)
    await config.x402.paymentOperations.releasePayment(operation, renewed.reason)
    if (config.paymentRecovery) {
      const recovered = await recoverPayment(renewed.operationId, config, { force: true })
      if (recovered && recovered.state !== 'reconciled') {
        throw new Error('durable payment release is still pending')
      }
    }
    return await persistTaskIfCurrent(taskStore, leasedTask, clearPaymentReleaseRecord(leasedTask))
  } catch (error) {
    const retained = await retainPaymentRelease(taskStore, task.id, renewed.lease.id, error)
    console.error(`[a2a] payment release recovery failed for ${task.id}:`, errorText(error))
    return retained ?? leasedTask
  }
}

export async function recoverPaymentMarkerIfNeeded(task: Task, ctx: A2AContext): Promise<Task> {
  const marker = readPaymentRecoveryMarker(task)
  if (!marker || !ctx.config.paymentRecovery) return task
  try {
    const record = await recoverPayment(marker.id, ctx.config)
    return record?.state === 'reconciled' ? await clearReconciledPaymentRecoveryMarker(task, ctx) : task
  } catch (error) {
    console.error(`[a2a] durable payment recovery failed for ${task.id}:`, errorText(error))
    return task
  }
}

async function clearReconciledPaymentRecoveryMarker(task: Task, ctx: A2AContext): Promise<Task> {
  const marker = readPaymentRecoveryMarker(task)
  const recovery = ctx.config.paymentRecovery
  if (!marker || !recovery) return task
  if ((await recovery.store.get(marker.id))?.state !== 'reconciled') return task
  const cleared = clearPaymentRecoveryMarker(task)
  if (cleared.status.state === 'working' || cleared.status.state === 'submitted') {
    return failTask({ taskStore: ctx.taskStore }, task, cleared, TASK_EXECUTION_RECOVERY_METADATA_KEY, {
      error: 'payment recovery completed without a task result',
    })
  }
  return persistTaskIfCurrent(ctx.taskStore, task, cleared)
}

function withPaymentRecoveryMarker(task: Task, recoveryId: string): Task {
  return withTaskMetadata(task, PAYMENT_RECOVERY_METADATA_KEY, {
    version: 1,
    id: recoveryId,
  } satisfies TaskPaymentRecoveryMarker)
}

function clearPaymentReleaseRecord(task: Task): Task {
  return clearTaskMetadata(task, PAYMENT_RELEASE_METADATA_KEY)
}

function retainPaymentRelease(
  taskStore: TaskStateStore,
  taskId: string,
  leaseId: string,
  error: unknown,
): Promise<Task | undefined> {
  return retainForRecovery(taskStore, taskId, leaseId, PAYMENT_RELEASE_METADATA_KEY, readPaymentReleaseRecord, error)
}

function readPaymentReleaseRecord(task: Task): PaymentReleaseRecord | undefined {
  const raw = task.metadata?.[PAYMENT_RELEASE_METADATA_KEY]
  if (!raw || typeof raw !== 'object') return undefined
  const record = raw as Partial<PaymentReleaseRecord>
  if (
    record.version !== 1 ||
    !isTaskLease(record.lease) ||
    !isText(record.agentSlug) ||
    !isText(record.requestId) ||
    !isText(record.operationId) ||
    record.paymentOperation?.operationId !== record.operationId ||
    typeof record.reason !== 'string'
  ) return undefined
  try {
    deserializePaymentOperation(record.paymentOperation)
  } catch {
    return undefined
  }
  return record as PaymentReleaseRecord
}
