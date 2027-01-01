import {
  type AuthorizedRequest,
  releasePaymentAfterFailure,
  settleAndRecord,
  type SettleAndRecordOptions,
} from '../dispatch'
import { errorText } from '../error-text'
import type { PaymentOperation } from '../payment-operations'
import {
  deserializePaymentOperation,
  serializePaymentOperation,
  type SerializedPaymentOperation,
} from '../payment-recovery'
import { recoverPayment } from '../payment-recovery-worker'
import type { PaymentMethod, SandboxExecutionBudget, SandboxUsageReceipt } from '../types'
import type { A2AContext } from './context'
import {
  clearPaymentRecoveryMarker,
  readPaymentRecoveryMarker,
  releaseTaskPayment,
} from './payment-recovery'
import { clearTaskMetadata, isTaskLease, newTaskLease, withTaskMetadata } from './task-metadata'
import {
  agentMessage,
  compareAndSetTask,
  failTask,
  isTerminal,
  persistTaskIfCurrent,
  retainForRecovery,
  type RecoverableStep,
  type TaskStateStore,
  withStatus,
} from './task-state'
import { responseTextToArtifact } from './translate'
import type { Artifact, Task } from './types'

const FINALIZING_METADATA_KEY = 'gatewayFinalizing'

export type FinalizationState = 'completed' | 'input-required' | 'canceled'

export interface FinalizationRecord extends RecoverableStep {
  /** Absent on historical records with additive reasoning/tool charges. */
  tokenAccounting?: 'inclusive'
  version: 1
  agentSlug: string
  requestId: string
  consumerId: string
  paymentMethod: PaymentMethod
  startMs: number
  operationId: string | null
  paymentOperation: SerializedPaymentOperation | null
  receipt: SandboxUsageReceipt
  artifact: Artifact | null
  inputRequired: boolean
  inputRequiredPrompt?: string
  finalState?: FinalizationState
  maxOutputTokens: number
  executionBudget: SandboxExecutionBudget
  usageRecorded: boolean
}

export function buildFinalizationRecord(
  authz: AuthorizedRequest,
  receipt: SandboxUsageReceipt,
  artifact: Artifact | null,
  inputRequired: boolean,
  inputRequiredPrompt: string | undefined,
  finalState: FinalizationState = inputRequired ? 'input-required' : 'completed',
): FinalizationRecord {
  const operation = authz.paymentOperation
  return {
    version: 1,
    tokenAccounting: 'inclusive',
    lease: newTaskLease(),
    agentSlug: authz.agent.slug,
    requestId: authz.requestId,
    consumerId: authz.consumerId,
    paymentMethod: authz.paymentMethod,
    startMs: authz.startMs,
    operationId: operation?.operationId ?? null,
    paymentOperation: operation ? serializePaymentOperation(operation) : null,
    receipt,
    artifact,
    inputRequired,
    ...(inputRequiredPrompt ? { inputRequiredPrompt } : {}),
    finalState,
    maxOutputTokens: authz.maxOutputTokens,
    executionBudget: authz.executionBudget,
    usageRecorded: false,
  }
}

export function withFinalizationRecord(task: Task, record: FinalizationRecord): Task {
  return withTaskMetadata(task, FINALIZING_METADATA_KEY, record)
}

export function readFinalizationRecord(task: Task): FinalizationRecord | undefined {
  const raw = task.metadata?.[FINALIZING_METADATA_KEY]
  if (!raw || typeof raw !== 'object') return undefined
  const record = raw as Partial<FinalizationRecord>
  return (record.tokenAccounting === undefined || record.tokenAccounting === 'inclusive') &&
    record.version === 1 && isTaskLease(record.lease)
    ? record as FinalizationRecord
    : undefined
}

export function isTaskFinalizing(task: Task): boolean {
  const marker = task.metadata?.[FINALIZING_METADATA_KEY]
  return marker === true || (typeof marker === 'object' && marker !== null)
}

export function clearFinalizationMarker(task: Task): Task {
  return clearTaskMetadata(task, FINALIZING_METADATA_KEY)
}

/**
 * Store the record that settles a task. The compare-and-set decides every race. A write
 * that only changed the task is not a reason to drop a finished run, so it starts again
 * from the stored task while `mayFinalize` accepts it.
 */
export async function beginFinalization(
  taskStore: TaskStateStore,
  task: Task,
  record: FinalizationRecord,
  mayFinalize: (current: Task) => boolean,
): Promise<{ kind: 'begun'; task: Task } | { kind: 'lost'; task: Task | undefined }> {
  let current: Task | undefined = task
  for (let attempt = 0; attempt < 8; attempt += 1) {
    if (!current || isTaskFinalizing(current) || !mayFinalize(current)) return { kind: 'lost', task: current }
    const finalizing = withFinalizationRecord(current, record)
    if (await compareAndSetTask(taskStore, current, finalizing)) return { kind: 'begun', task: finalizing }
    current = await taskStore.get(task.id)
  }
  throw new Error(`A2A task '${task.id}' changed too many times before settlement`)
}

export async function markUsageRecorded(taskStore: TaskStateStore, task: Task): Promise<Task> {
  const record = readFinalizationRecord(task)
  if (!record || record.usageRecorded) return task
  return persistTaskIfCurrent(taskStore, task, withFinalizationRecord(task, { ...record, usageRecorded: true }))
}

export function retainFinalization(
  taskStore: TaskStateStore,
  taskId: string,
  leaseId: string,
  error: unknown,
): Promise<Task | undefined> {
  return retainForRecovery(taskStore, taskId, leaseId, FINALIZING_METADATA_KEY, readFinalizationRecord, error)
}

/** Settle a task that carries its finalization record, then store the state that record names. */
export async function settleFinalizingTask(
  authz: AuthorizedRequest,
  task: Task,
  record: FinalizationRecord,
  ctx: A2AContext,
  options: SettleAndRecordOptions = {},
): Promise<Task> {
  let current = task
  const markRecorded = async () => { current = await markUsageRecorded(ctx.taskStore, current) }
  await settleAndRecord(authz.agent, authz, record.receipt, ctx.config, ctx.state.obs, {
    ...options,
    onUsageRecorded: markRecorded,
  })
  await markRecorded()
  return storeFinalizationResult(current, record, ctx)
}

async function storeFinalizationResult(task: Task, record: FinalizationRecord, ctx: A2AContext): Promise<Task> {
  const result = finalizationResultTask(task, record)
  if (await compareAndSetTask(ctx.taskStore, task, result)) return result
  return await ctx.taskStore.get(task.id) ?? result
}

export async function completeCanceledTask(
  authz: AuthorizedRequest,
  task: Task,
  responseText: string,
  usage: SandboxUsageReceipt | undefined,
  workObserved: boolean,
  ctx: A2AContext,
): Promise<Task> {
  const artifact = responseText ? responseTextToArtifact(responseText, `${task.id}-artifact-0`) : null
  if (!usage) {
    await releaseTaskPayment(authz, task, ctx, 'a2a task canceled', workObserved)
    const current = await ctx.taskStore.get(task.id)
    const canceled = current?.status.state === 'canceled' ? current : withStatus(current ?? task, 'canceled')
    return persistTaskIfCurrent(
      ctx.taskStore,
      current ?? task,
      artifact ? { ...canceled, artifacts: [artifact] } : canceled,
    )
  }

  const record = buildFinalizationRecord(authz, usage, artifact, false, undefined, 'canceled')
  const begun = await beginFinalization(
    ctx.taskStore,
    await ctx.taskStore.get(task.id) ?? task,
    record,
    (current) => current.status.state === 'canceled' || !isTerminal(current.status.state),
  )
  if (begun.kind === 'lost') {
    if (begun.task) return begun.task
    throw new Error(`A2A task '${task.id}' disappeared before cancellation settlement`)
  }

  try {
    return await settleFinalizingTask(authz, begun.task, record, ctx)
  } catch (settlementError) {
    await releasePaymentAfterFailure(authz, ctx.config, errorText(settlementError), true)
    const retained = await retainFinalization(ctx.taskStore, task.id, record.lease.id, settlementError)
    console.error(`[a2a] canceled task settlement retained for ${authz.requestId}:`, errorText(settlementError))
    return retained ?? begun.task
  }
}

export async function recoverFinalizationIfNeeded(
  task: Task,
  ctx: A2AContext,
  requestedAgentSlug: string,
  options: { force?: boolean } = {},
): Promise<Task> {
  if (!isTaskFinalizing(task)) return task
  const { config, taskStore } = ctx
  const record = readFinalizationRecord(task)
  if (!record) {
    return expireFinalization(task, ctx, null, 'A2A finalization record is missing')
  }
  if (!options.force && record.lease.expiresAt > Date.now()) return task

  const renewed: FinalizationRecord = { ...record, lease: newTaskLease() }
  const leasedTask = withFinalizationRecord(task, renewed)
  if (!await compareAndSetTask(taskStore, task, leasedTask)) return await taskStore.get(task.id) ?? task

  const paymentRecovery = config.paymentRecovery && readPaymentRecoveryMarker(leasedTask)
  try {
    const agent = await config.resolveAgent(renewed.agentSlug || requestedAgentSlug)
    if (!agent || !agent.enabled) throw new Error('A2A recovery agent is unavailable')

    let recovered: Task
    if (paymentRecovery) {
      const recovery = await recoverPayment(paymentRecovery.id, config, { force: true, usage: renewed.receipt })
      if (recovery?.state !== 'reconciled') {
        throw new Error('durable payment finalization is still pending')
      }
      recovered = await storeFinalizationResult(await markUsageRecorded(taskStore, leasedTask), renewed, ctx)
    } else {
      const paymentOperation = await currentPaymentOperation(renewed, ctx)
      const markerId = readPaymentRecoveryMarker(leasedTask)?.id
      recovered = await settleFinalizingTask({
        tokenAccounting: renewed.tokenAccounting ?? 'additive',
        agent,
        consumerId: renewed.consumerId,
        paymentMethod: renewed.paymentMethod,
        keyInfo: null,
        userMessage: '[recovered A2A task]',
        rateLimitRemaining: undefined,
        requestId: renewed.requestId,
        startMs: renewed.startMs,
        maxOutputTokens: renewed.maxOutputTokens,
        executionBudget: renewed.executionBudget,
        requiredPaymentAmount: 0n,
        paymentPayload: null,
        ...(markerId ? { paymentRecoveryId: markerId } : {}),
        ...(paymentOperation ? { paymentOperation, paymentOperationAcquired: true } : {}),
      }, leasedTask, renewed, ctx, {
        usageAlreadyRecorded: renewed.usageRecorded === true,
        paymentAlreadySettled: paymentOperation?.state === 'settled',
      })
    }
    await ctx.deliverPush(recovered)
    return recovered
  } catch (error) {
    console.error(`[a2a] finalization recovery failed for ${task.id}:`, errorText(error))
    if (paymentRecovery || (renewed.operationId && renewed.paymentOperation)) {
      const retained = await retainFinalization(taskStore, task.id, renewed.lease.id, error)
      if (retained) return retained
    }
    return expireFinalization(leasedTask, ctx, renewed, errorText(error))
  }
}

/** The durable state of the payment this record settles, or nothing when no operation pays for it. */
async function currentPaymentOperation(
  record: FinalizationRecord,
  ctx: A2AContext,
): Promise<PaymentOperation | undefined> {
  if (!record.operationId && !record.paymentOperation) return undefined
  if (!record.operationId || !record.paymentOperation) {
    throw new Error('A2A payment operation recovery record is incomplete')
  }
  if (record.operationId !== record.paymentOperation.operationId) {
    throw new Error('A2A payment operation recovery id does not match')
  }
  const operations = ctx.config.x402.paymentOperations
  if (!operations) throw new Error('A2A payment operation recovery is not configured')
  const { operationId } = deserializePaymentOperation(record.paymentOperation)
  const current = await operations.getPaymentOperation(operationId)
  if (current.state === 'not-found') {
    throw new Error('A2A payment operation disappeared during finalization recovery')
  }
  if (current.operationId !== operationId) {
    throw new Error('A2A payment operation recovery returned a different operation')
  }
  return current
}

function finalizationResultTask(task: Task, record: FinalizationRecord): Task {
  const cleanTask = clearPaymentRecoveryMarker(clearFinalizationMarker(task))
  const finalState = record.finalState ?? (
    task.status.state === 'canceled'
      ? 'canceled'
      : record.inputRequired
        ? 'input-required'
        : 'completed'
  )
  if (finalState === 'canceled') {
    return withStatus(cleanTask, 'canceled', undefined, record.artifact ? [record.artifact] : cleanTask.artifacts)
  }
  if (finalState === 'input-required') {
    return withStatus(
      cleanTask,
      'input-required',
      record.inputRequiredPrompt ? agentMessage(cleanTask, record.inputRequiredPrompt) : undefined,
      record.artifact ? [record.artifact] : cleanTask.artifacts,
    )
  }
  return withStatus(cleanTask, 'completed', undefined, record.artifact ? [record.artifact] : cleanTask.artifacts)
}

function expireFinalization(
  task: Task,
  ctx: A2AContext,
  record: FinalizationRecord | null,
  reason: string,
): Promise<Task> {
  return failTask(ctx, task, clearFinalizationMarker(task), 'gatewayFinalizationRecovery', {
    operationId: record?.operationId ?? null,
    error: reason,
  })
}
