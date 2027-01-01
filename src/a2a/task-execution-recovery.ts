import { maximumBillableInputTokens } from '../dispatch'
import { errorText } from '../error-text'
import { recoverPayment } from '../payment-recovery-worker'
import type { SandboxPromptResult, SandboxUsageReceipt } from '../types'
import type { A2AContext } from './context'
import { getTaskExecutionSource } from './detached-sandbox'
import {
  clearTaskExecution,
  hasActiveTaskExecution,
  hasExpiredTaskExecution,
  inspectTaskExecution,
  readTaskExecutionReference,
  TASK_EXECUTION_RECOVERY_METADATA_KEY,
} from './execution-fence'
import {
  readPaymentRecoveryMarker,
  recoverPaymentMarkerIfNeeded,
  recoverPaymentReleaseIfNeeded,
} from './payment-recovery'
import {
  buildFinalizationRecord,
  isTaskFinalizing,
  recoverFinalizationIfNeeded,
  withFinalizationRecord,
} from './task-finalization'
import {
  agentMessage,
  compareAndSetTask,
  failTask,
  isSettled,
  withStatus,
} from './task-state'
import { readTaskOrigin, readTaskSubmission, recoverSubmissionIfNeeded } from './task-submission-recovery'
import { latestUserText, responseTextToArtifact } from './translate'
import type { Task } from './types'

/** Finish what a request or worker that is gone left open on a stored task. */
export async function recoverTask(task: Task, ctx: A2AContext, requestedAgentSlug: string): Promise<Task> {
  let current = await recoverPaymentReleaseIfNeeded(task, ctx)
  current = await recoverFinalizationIfNeeded(current, ctx, requestedAgentSlug)
  current = await recoverPaymentMarkerIfNeeded(current, ctx)
  current = await recoverExpiredExecutionIfNeeded(current, ctx, requestedAgentSlug)
  return hasActiveTaskExecution(current) ? current : recoverSubmissionIfNeeded(current, ctx)
}

export async function reconcileTaskExecution(
  task: Task,
  ctx: A2AContext,
  requestedAgentSlug: string,
  allowActive = false,
): Promise<Task> {
  if (isSettled(task.status.state) || (hasActiveTaskExecution(task) && !allowActive)) return task
  const source = await getTaskExecutionSource(task, ctx, requestedAgentSlug)
  if (!source) return task
  // `result()` blocks until the run is terminal, so reconciliation must never
  // reach it while the sandbox still owns the run — a lapsed lease says the
  // owner is gone, not that the run stopped.
  if (await source.isRunning()) return task
  const result = await source.result()
  if (result.executionId !== undefined && result.executionId !== source.reference.executionId) {
    throw new Error('A2A task execution result does not match its stored execution')
  }
  const current = await ctx.taskStore.get(task.id) ?? task
  if (isSettled(current.status.state) || isTaskFinalizing(current)) return current
  if (readTaskExecutionReference(current)?.executionId !== source.reference.executionId) return current

  const state = taskStateFromSandboxResult(result)
  if (state === 'working') return current
  const paymentRecoveryId = readPaymentRecoveryMarker(current)?.id
  if (state === 'failed' || state === 'canceled') {
    const next = withStatus(
      current,
      state,
      result.error ? agentMessage(current, result.error) : undefined,
    )
    if (await compareAndSetTask(ctx.taskStore, current, next)) {
      await ctx.deliverPush(next)
      return next
    }
    return await ctx.taskStore.get(task.id) ?? next
  }
  const receipt = promptResultReceipt(result)
  if (paymentRecoveryId) {
    if (!ctx.config.paymentRecovery) throw new Error('A2A durable payment recovery is unavailable')
    const recovered = await recoverPayment(paymentRecoveryId, ctx.config, { force: true, usage: receipt })
    if (recovered?.state !== 'reconciled') return current
  }

  const inspection = inspectTaskExecution(current)
  if (inspection.state !== 'valid') return current
  const agent = await ctx.config.resolveAgent(readTaskOrigin(current)?.agentSlug ?? requestedAgentSlug)
  if (!agent || !agent.enabled) throw new Error('A2A task execution agent is unavailable')
  const submission = readTaskSubmission(current)
  if (!submission || submission.requestId !== inspection.marker.requestId || submission.agentId !== agent.id) {
    throw new Error(`A2A task '${current.id}' execution context is unavailable`)
  }
  const userMessage = latestUserText(current) ?? '[recovered A2A task]'
  const maxOutputTokens = ctx.config.maxOutputTokens ?? ctx.config.defaultOutputTokens ?? 1024
  const maxReasoningTokens = ctx.config.executionBudget?.maxReasoningTokens ?? maxOutputTokens
  const maxToolTokens = ctx.config.executionBudget?.maxToolTokens ?? maxOutputTokens
  const maxToolCalls = ctx.config.executionBudget?.maxToolCalls ?? 8
  const maxInputTokens = maximumBillableInputTokens(agent, userMessage)
  const executionBudget = {
    maxInputTokens,
    maxOutputTokens,
    maxReasoningTokens,
    maxToolTokens,
    maxToolCalls,
    maxProviderCostUsd: ctx.config.executionBudget?.maxProviderCostUsd ?? (
      (maxInputTokens + maxOutputTokens + maxReasoningTokens + maxToolTokens) * agent.pricePerTokenUsd
    ),
  }
  const parsedStartMs = Date.parse(current.status.timestamp)
  const authz = {
    agent,
    consumerId: submission.consumerId,
    paymentMethod: 'apikey' as const,
    keyInfo: null,
    userMessage,
    rateLimitRemaining: undefined,
    requestId: inspection.marker.requestId,
    startMs: Number.isFinite(parsedStartMs) ? parsedStartMs : Date.now(),
    maxOutputTokens,
    executionBudget,
    requiredPaymentAmount: 0n,
    paymentPayload: null,
    ...(paymentRecoveryId ? { paymentRecoveryId } : {}),
  }
  const text = result.response ? source.translateText(result.response) : ''
  const finalization = buildFinalizationRecord(
    authz,
    receipt,
    text ? responseTextToArtifact(text, `${current.id}-artifact-0`) : current.artifacts?.[0] ?? null,
    state === 'input-required',
    questionPrompt(result.question) ?? result.error,
    state === 'input-required' ? 'input-required' : 'completed',
  )
  const finalizingTask = withFinalizationRecord(current, finalization)
  if (!await compareAndSetTask(ctx.taskStore, current, finalizingTask)) {
    return await ctx.taskStore.get(task.id) ?? current
  }
  return recoverFinalizationIfNeeded(finalizingTask, ctx, agent.slug, { force: true })
}

/**
 * The runtime reports an awaiting-question run as a payload, so read a prompt
 * out of it rather than stringifying the object into the task status message.
 */
function questionPrompt(question: SandboxPromptResult['question']): string | undefined {
  if (!question) return undefined
  const entries = Array.isArray(question.questions) ? question.questions : [question.questions]
  for (const entry of entries) {
    if (typeof entry === 'string' && entry.length > 0) return entry
    const prompt = (entry as { prompt?: unknown } | null | undefined)?.prompt
    if (typeof prompt === 'string' && prompt.length > 0) return prompt
  }
  return undefined
}

function taskStateFromSandboxResult(result: SandboxPromptResult): Task['status']['state'] {
  const status = result.status.toLowerCase()
  if (result.success || status === 'success' || status === 'completed') return 'completed'
  if (
    status === 'awaiting_question' ||
    status === 'awaiting_interaction' ||
    status === 'input-required' ||
    status === 'input_required'
  ) return 'input-required'
  if (status === 'running' || status === 'queued' || status === 'working') return 'working'
  if (status === 'canceled' || status === 'cancelled') return 'canceled'
  return 'failed'
}

function promptResultReceipt(result: SandboxPromptResult): SandboxUsageReceipt {
  const inputTokens = result.usage?.inputTokens
  const outputTokens = result.usage?.outputTokens
  if (
    typeof inputTokens !== 'number' || !Number.isSafeInteger(inputTokens) || inputTokens < 0 ||
    typeof outputTokens !== 'number' || !Number.isSafeInteger(outputTokens) || outputTokens < 0
  ) throw new Error('sandbox detached result returned invalid usage')
  const providerCostUsd = result.costUsd ?? 0
  if (!Number.isFinite(providerCostUsd) || providerCostUsd < 0) {
    throw new Error('sandbox detached result returned invalid cost')
  }
  return {
    inputTokens,
    outputTokens,
    reasoningTokens: 0,
    toolTokens: 0,
    toolCallCount: 0,
    providerCostUsd,
    budgetEnforced: false,
  }
}

async function recoverExpiredExecutionIfNeeded(
  task: Task,
  ctx: A2AContext,
  requestedAgentSlug: string,
): Promise<Task> {
  if (task.status.state !== 'working') return task
  const inspection = inspectTaskExecution(task)
  if (inspection.state !== 'malformed') {
    if (isTaskFinalizing(task) || !hasExpiredTaskExecution(task)) return task
    try {
      const source = await getTaskExecutionSource(task, ctx, requestedAgentSlug)
      // The lease lapsed but the sandbox is still working. Failing the task
      // here would abandon a live run; a later poll settles it from its result.
      if (source && await source.isRunning()) return task
      const reconciled = await reconcileTaskExecution(task, ctx, requestedAgentSlug)
      if (reconciled !== task && (
        reconciled.status.state !== 'working' ||
        !hasExpiredTaskExecution(reconciled)
      )) return reconciled
    } catch (error) {
      console.error(`[a2a] detached execution reconciliation failed for ${task.id}:`, errorText(error))
    }
  }
  return failTask(ctx, task, clearTaskExecution(task), TASK_EXECUTION_RECOVERY_METADATA_KEY, {
    error: inspection.state === 'malformed'
      ? `A2A execution marker was malformed: ${inspection.reason}`
      : 'A2A execution lease expired before a task result was stored',
  })
}
