import type { Context } from 'hono'
import {
  type AuthorizedRequest,
  beginPaymentExecution,
  buildGatewaySandboxContext,
  markPaymentExecutionStarted,
  renewPaymentExecution,
} from '../dispatch'
import { errorText } from '../error-text'
import { SandboxStreamError } from '../sandbox-stream-error'
import type { SandboxUsageReceipt } from '../types'
import type { A2AContext } from './context'
import { dispatchDetachedSandboxStreamRich, taskExecutionTurnId } from './detached-sandbox'
import { attachTaskExecutionReference, claimTaskExecution, renewTaskExecution } from './execution-fence'
import { eventStreamResponse, fail, ok, sseEvent } from './jsonrpc'
import { releaseTaskPayment } from './payment-recovery'
import {
  buildFinalizationRecord,
  completeCanceledTask,
  retainFinalization,
  settleFinalizingTask,
  withFinalizationRecord,
} from './task-finalization'
import {
  compareAndSetTask,
  isSettled,
  nowIso,
  persistTaskIfCurrent,
  shouldPreserveTask,
  withStatus,
} from './task-state'
import { clearTaskSubmission } from './task-submission-recovery'
import { responseTextToArtifact, statusUpdate, textUpdate } from './translate'
import { A2A_ERROR_CODES, type JSONRPCRequest, type StreamingEvent, type Task } from './types'

/** How one message ended. `message/send` and `message/stream` only word it differently. */
type MessageOutcome =
  /** The run was paid for and its result is stored, here or by the worker that took the task over. */
  | { kind: 'settled'; task: Task }
  | { kind: 'canceled'; task: Task }
  /** The work is done but its payment is not. A later worker settles it from the record on the task. */
  | { kind: 'unsettled'; task: Task | undefined }
  | { kind: 'failed'; task: Task | undefined; error: unknown; message: string }

/** Run a paid message whose task is `submitted`, and answer in the form its method asks for. */
export async function executeMessage(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  authz: AuthorizedRequest,
  task: Task,
): Promise<Response> {
  const signal = ctx.cancels.register(task.id)
  let streaming = false
  try {
    const working: Task = { ...task, status: { state: 'working', timestamp: nowIso() } }
    if (!await compareAndSetTask(ctx.taskStore, task, working)) {
      const current = await releaseTaskPayment(authz, task, ctx, 'A2A task changed before execution started', false)
      if (current.status.state !== 'canceled') {
        return c.json(fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, `task '${task.id}' changed before execution`))
      }
      await ctx.deliverPush(current)
      return c.json(ok(req.id, current))
    }
    if (req.method === 'message/stream') {
      streaming = true
      return streamMessage(c, req, ctx, authz, working, signal)
    }
    const outcome = await runMessage(ctx, authz, working, signal)
    if (outcome.task) await ctx.deliverPush(outcome.task)
    if (outcome.kind === 'failed') {
      return c.json(fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, outcome.message))
    }
    return c.json(outcome.kind !== 'unsettled' && isSettled(outcome.task.status.state)
      ? ok(req.id, outcome.task)
      : fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, 'Payment settlement failed'))
  } finally {
    if (!streaming) ctx.cancels.clear(task.id)
  }
}

function streamMessage(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  authz: AuthorizedRequest,
  working: Task,
  signal: AbortSignal,
): Response {
  const encoder = new TextEncoder()
  const stream = new ReadableStream({
    start(ctrl) {
      const write = (text: string) => {
        if (ctrl.desiredSize === null) return
        try {
          ctrl.enqueue(encoder.encode(text))
        } catch {
          // The client can cancel between the desiredSize check and enqueue.
        }
      }
      const send = (event: StreamingEvent) => write(sseEvent(req.id, event))
      const keepaliveTimer = setInterval(() => write(': keep-alive\n\n'), 15_000)
      void (async () => {
        try {
          send(statusUpdate(working))
          const outcome = await runMessage(ctx, authz, working, signal, (delta) => send(textUpdate(working, delta)))
          if (outcome.task) {
            if (outcome.kind === 'settled' && outcome.task.status.state === 'completed') {
              send(textUpdate(working, '', true))
            }
            send(statusUpdate(outcome.task))
            await ctx.deliverPush(outcome.task)
          }
          if (outcome.kind === 'failed') await reportStreamError(ctx, authz, outcome.error)
        } finally {
          clearInterval(keepaliveTimer)
          ctx.cancels.clear(working.id)
          try {
            if (ctrl.desiredSize !== null) ctrl.close()
          } catch {
            // The response may already be closed by client cancellation.
          }
        }
      })()
    },
    // Closing the response only ends observation. The detached sandbox run
    // remains owned by the task until it reaches a terminal state.
  })
  return eventStreamResponse(c, stream, {
    'X-Request-Id': authz.requestId,
    'X-Agent-Slug': authz.agent.slug,
    'X-Task-Id': working.id,
  })
}

async function reportStreamError(ctx: A2AContext, authz: AuthorizedRequest, error: unknown): Promise<void> {
  try {
    await ctx.state.obs?.onStreamError?.(
      { requestId: authz.requestId, agentSlug: authz.agent.slug, startMs: authz.startMs },
      { consumerId: authz.consumerId, errorMessage: errorText(error) },
    )
  } catch (observerError) {
    console.error(`[a2a] stream observer failed for ${authz.requestId}:`, errorText(observerError))
  }
}

/** Run one message in its sandbox, settle it and store its result. Every way this can end is a `MessageOutcome`. */
async function runMessage(
  ctx: A2AContext,
  authz: AuthorizedRequest,
  working: Task,
  signal: AbortSignal,
  onText?: (delta: string) => void,
): Promise<MessageOutcome> {
  const { config, taskStore } = ctx
  const { id } = working
  let task = working
  let text = ''
  let usage: SandboxUsageReceipt | undefined
  let question: { prompt?: string } | undefined
  let workObserved = false
  let runEnded = false
  let finalizationLeaseId: string | undefined
  try {
    for await (const event of dispatchDetachedSandboxStreamRich(
      {
        turnId: taskExecutionTurnId(working),
        onExecutionAccepted: async (reference) => {
          task = await attachTaskExecutionReference(taskStore, task, authz.requestId, reference)
        },
      },
      authz.agent,
      authz.userMessage,
      authz.consumerId,
      config,
      signal,
      id,
      authz.maxOutputTokens,
      async () => {
        task = await claimTaskExecution(taskStore, task, authz.requestId)
        await beginPaymentExecution(authz, config)
      },
      authz.paymentOperation !== undefined || authz.mppChargeOperation !== undefined,
      async () => {
        workObserved = true
        await markPaymentExecutionStarted(authz, config)
      },
      authz.executionBudget.maxInputTokens,
      async () => {
        task = await renewTaskExecution(taskStore, id, authz.requestId)
        await renewPaymentExecution(authz, config)
      },
      buildGatewaySandboxContext(authz),
    )) {
      if (event.kind === 'usage') {
        usage = event.usage
        continue
      }
      workObserved = true
      if (event.kind === 'text') {
        text += event.delta
        onText?.(event.delta)
      } else if (event.kind === 'input-required') {
        question = { prompt: event.prompt }
      }
    }
    runEnded = true
    if (signal.aborted) {
      return { kind: 'canceled', task: await completeCanceledTask(authz, task, text, usage, workObserved, ctx) }
    }
    if (!usage) throw new Error('sandbox did not provide a usage receipt')

    // A question without words keeps the answer that the task already has.
    const artifact = text || !question ? responseTextToArtifact(text, `${id}-artifact-0`) : null
    const record = buildFinalizationRecord(authz, usage, artifact, question !== undefined, question?.prompt)
    const finalizing = withFinalizationRecord(task, record)
    // The durable compare-and-set decides the race against a cancellation.
    if (!await compareAndSetTask(taskStore, task, finalizing)) {
      const current = await taskStore.get(id)
      if (current?.status.state !== 'canceled') throw new Error('A2A task changed before payment settlement')
      return { kind: 'canceled', task: await completeCanceledTask(authz, current, text, usage, workObserved, ctx) }
    }
    finalizationLeaseId = record.lease.id
    return { kind: 'settled', task: await settleFinalizingTask(authz, finalizing, record, ctx) }
  } catch (error) {
    const released = await releaseTaskPayment(
      authz,
      task,
      ctx,
      errorText(error),
      workObserved || usage !== undefined,
      error instanceof SandboxStreamError ? usage : undefined,
    )
    if (finalizationLeaseId) {
      return { kind: 'unsettled', task: await retainFinalization(taskStore, id, finalizationLeaseId, error) }
    }
    const message = runEnded ? 'Payment settlement failed' : errorText(error)
    try {
      const current = await taskStore.get(id) ?? released
      const failed = shouldPreserveTask(current) ? current : withStatus(clearTaskSubmission(current), 'failed')
      return { kind: 'failed', task: await persistTaskIfCurrent(taskStore, current, failed), error, message }
    } catch (taskError) {
      console.error(`[a2a] failed to persist failed task ${id}:`, errorText(taskError))
      return { kind: 'failed', task: undefined, error, message }
    }
  }
}
