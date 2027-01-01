import type { Context } from 'hono'
import { errorText } from '../error-text'
import type { A2AContext } from './context'
import { getTaskExecutionSource, type TaskExecutionSource } from './detached-sandbox'
import { hasActiveTaskExecution } from './execution-fence'
import { eventStreamResponse, fail, ok, sseEvent } from './jsonrpc'
import { loadTask } from './task-access'
import { reconcileTaskExecution, recoverTask } from './task-execution-recovery'
import { isTaskFinalizing } from './task-finalization'
import { compareAndSetTask, isSettled, isTerminal, withStatus } from './task-state'
import { statusUpdate, textUpdate } from './translate'
import {
  A2A_ERROR_CODES,
  type JSONRPCRequest,
  type Task,
  type TaskIdParams,
  type StreamingEvent,
} from './types'

/** The task a method names, after its caller passed the access check and anything left open was finished. */
async function openTask(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
): Promise<{ task: Task; slug: string; params: TaskIdParams } | Response> {
  const params = req.params as TaskIdParams | undefined
  if (typeof params?.id !== 'string') {
    return c.json(fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, 'params.id required'))
  }
  const stored = await loadTask(c, req, ctx, params.id)
  if (stored instanceof Response) return stored
  const slug = c.req.param('slug') ?? ''
  return { task: await recoverTask(stored, ctx, slug), slug, params }
}

export async function handleTasksGet(c: Context, req: JSONRPCRequest, ctx: A2AContext): Promise<Response> {
  const opened = await openTask(c, req, ctx)
  if (opened instanceof Response) return opened
  return c.json(ok(req.id, await reconcileTaskExecution(opened.task, ctx, opened.slug, true)))
}

export async function handleTasksCancel(c: Context, req: JSONRPCRequest, ctx: A2AContext): Promise<Response> {
  const opened = await openTask(c, req, ctx)
  if (opened instanceof Response) return opened
  const { task, slug } = opened
  const refuse = (message: string) =>
    c.json(fail(req.id, A2A_ERROR_CODES.TASK_NOT_CANCELABLE, `task '${task.id}' ${message}`))
  if (isTerminal(task.status.state)) return refuse(`is in terminal state '${task.status.state}'`)
  if (isTaskFinalizing(task)) return refuse('is being finalized')
  if (hasActiveTaskExecution(task) && !ctx.cancels.has(task.id)) return refuse('has an active execution fence')

  let execution: TaskExecutionSource | undefined
  let candidate = task
  try {
    execution = await getTaskExecutionSource(task, ctx, slug)
  } catch (error) {
    return executionError(c, req, error)
  }
  if (execution) {
    let interrupted: { cancelled: boolean }
    try {
      interrupted = await execution.interrupt()
    } catch (error) {
      return executionError(c, req, error)
    }
    if (!interrupted.cancelled) {
      candidate = await reconcileTaskExecution(task, ctx, slug, true)
      if (isSettled(candidate.status.state)) return refuse(`is in state '${candidate.status.state}'`)
    }
  }
  for (let attempt = 0; attempt < 8; attempt += 1) {
    if (isTerminal(candidate.status.state)) return refuse('changed before cancellation')
    if (isTaskFinalizing(candidate)) return refuse('is being finalized')
    if (hasActiveTaskExecution(candidate) && !ctx.cancels.has(candidate.id) && !execution) {
      return refuse('has an active execution fence')
    }
    const canceled = withStatus(candidate, 'canceled')
    if (await compareAndSetTask(ctx.taskStore, candidate, canceled)) {
      // A run in this process ends the task and tells its webhooks itself.
      if (!ctx.cancels.cancel(task.id)) await ctx.deliverPush(canceled)
      return c.json(ok(req.id, canceled))
    }
    const current = await ctx.taskStore.get(task.id)
    if (!current) {
      return c.json(fail(req.id, A2A_ERROR_CODES.TASK_NOT_FOUND, `task '${task.id}' not found`))
    }
    candidate = current
  }
  return c.json(fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, 'task changed before cancellation'))
}

export async function handleTasksResubscribe(c: Context, req: JSONRPCRequest, ctx: A2AContext): Promise<Response> {
  const opened = await openTask(c, req, ctx)
  if (opened instanceof Response) return opened
  const { task, slug, params } = opened
  const headers = { 'X-Task-Id': task.id }
  let execution: TaskExecutionSource | undefined
  try {
    if (!isSettled(task.status.state)) execution = await getTaskExecutionSource(task, ctx, slug)
  } catch (error) {
    return executionError(c, req, error)
  }
  if (!execution) return eventStreamResponse(c, sseEvent(req.id, statusUpdate(task)), headers)
  const source = execution
  const observation = new AbortController()
  const abortObservation = () => observation.abort()
  if (c.req.raw.signal.aborted) abortObservation()
  else c.req.raw.signal.addEventListener('abort', abortObservation, { once: true })
  const encoder = new TextEncoder()
  const stream = new ReadableStream({
    start(ctrl) {
      void (async () => {
        const send = (value: StreamingEvent, eventId?: string) => {
          if (ctrl.desiredSize === null) return
          try {
            ctrl.enqueue(encoder.encode(sseEvent(req.id, value, eventId)))
          } catch {
            observation.abort()
          }
        }
        send(statusUpdate(task))
        let observationError: unknown
        try {
          for await (const event of source.events({
            ...(params.lastEventId ? { since: params.lastEventId } : {}),
            signal: observation.signal,
          })) {
            if (event.type === 'message.part.updated' && event.data?.delta) {
              send(textUpdate(task, source.translateText(event.data.delta)), event.id)
            }
          }
        } catch (error) {
          observationError = error
        }
        if (!observation.signal.aborted) {
          try {
            send(statusUpdate(await reconcileTaskExecution(task, ctx, slug, true), observationError))
          } catch (error) {
            send({ ...statusUpdate(await ctx.taskStore.get(task.id) ?? task, error), final: false })
          }
        }
        c.req.raw.signal.removeEventListener('abort', abortObservation)
        try { ctrl.close() } catch { /* client disconnected */ }
      })()
    },
    cancel: abortObservation,
  })
  return eventStreamResponse(c, stream, headers)
}

function executionError(c: Context, req: JSONRPCRequest, error: unknown): Response {
  return c.json(fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, errorText(error)))
}
