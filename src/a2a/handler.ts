/**
 * A2A JSON-RPC method dispatcher. Both `message/send` and `message/stream`
 * route through the shared `authenticateAndGuard` + `dispatchSandboxStream`
 * + `settleAndRecord` pipeline so every protocol surface gets the same
 * payment, rate-limit, injection, and authorization guarantees.
 *
 * State the dispatcher owns:
 *   - the task store (durable record of every task we accepted)
 *   - an in-process map of active AbortControllers so `tasks/cancel` can
 *     interrupt a still-running `dispatchSandboxStream`
 */

import type { Context } from 'hono'
import {
  ApiKeyRequestClaimUnavailableError,
  ApiKeyRequestLimitExceededError,
} from '../api-keys'
import {
  type AuthorizedRequest,
  type GatewayState,
  authenticateAndGuard,
  claimPayment,
} from '../dispatch'
import { errorText } from '../error-text'
import type {
  ChatMessage,
  GatewayConfig,
} from '../types'
import { buildAgentCard } from './agent-card'
import { a2aConfig, type A2AContext } from './context'
import { fail, ok, parseEnvelope } from './jsonrpc'
import { executeMessage } from './message-execution'
import {
  attachPaymentRecoveryMarker,
  hasPaymentReleaseRecovery,
  preservePaymentRecoveryMarker,
  releaseTaskPayment,
  retainPaymentRecoveryMarker,
} from './payment-recovery'
import {
  deletePushConfig,
  getPushConfig,
  handlePushConfig,
  listPushConfigs,
  setPushConfig,
} from './push-config-methods'
import type { PushNotificationStore } from './push-notifications'
import { loadTask } from './task-access'
import { TaskCancellationRegistry } from './task-cancellation'
import { recoverTask } from './task-execution-recovery'
import { cryptoRandomId } from './task-metadata'
import { handleTasksCancel, handleTasksGet, handleTasksResubscribe } from './task-methods'
import { deliverTaskPush } from './task-push-delivery'
import { compareAndSetTask, isTerminal, nowIso, withStatus } from './task-state'
import type { TaskStore } from './task-store'
import { clearTaskSubmission, withTaskOrigin, withTaskSubmission } from './task-submission-recovery'
import { extractTextFromMessage } from './translate'
import {
  A2A_ERROR_CODES,
  type JSONRPCRequest,
  type Message,
  type MessageSendParams,
  type Task,
} from './types'

const MAX_A2A_BODY_BYTES = 64 * 1024

class RequestBodyTooLargeError extends Error {}

export function createA2AHandlers(deps: {
  config: GatewayConfig
  state: GatewayState
  taskStore: TaskStore
  pushStore?: PushNotificationStore
}) {
  const { config, state, pushStore } = deps
  const push = a2aConfig(config)
  const taskStore = requireAtomicTaskStore(deps.taskStore)
  const ctx: A2AContext = {
    config,
    state,
    taskStore,
    pushStore,
    cancels: new TaskCancellationRegistry(),
    deliverPush: (task) => deliverTaskPush(task, {
      taskStore,
      pushStore,
      demoMode: config.x402.demoMode === true,
      webhookSecret: push?.webhookSecret,
      fetcher: push?.pushFetcher,
      urlValidator: push?.pushUrlValidator,
      onDeliveryFailure: (failedTask, result) => {
        void state.obs?.onStreamError?.(
          { requestId: result.taskId, agentSlug: failedTask.id, startMs: Date.now() },
          {
            consumerId: result.configId,
            errorMessage: `push delivery failed (${result.status ?? 'no-status'}): ${result.error ?? 'non-2xx'}`,
          },
        )
      },
    }),
  }

  // GET /:slug/.well-known/agent.json
  const handleAgentCard = async (c: Context): Promise<Response> => {
    const slug = c.req.param('slug')
    if (!slug) return c.json({ error: 'slug required' }, 400)
    const agent = await config.resolveAgent(slug)
    if (!agent || !agent.enabled) {
      return c.json({ error: 'Agent not found or not published' }, 404)
    }
    const url = new URL(c.req.url)
    const agentUrl = `${url.origin}${url.pathname.replace(/\/\.well-known\/agent\.json$/, '')}`
    return c.json(buildAgentCard(agent, config, agentUrl))
  }

  // POST /:slug — JSON-RPC dispatcher
  const handleJsonRpc = async (c: Context): Promise<Response> => {
    const slug = c.req.param('slug')
    if (!slug) {
      return c.json(fail(null, A2A_ERROR_CODES.INVALID_REQUEST, 'slug required'), 400)
    }

    // Body size limit (DoS prevention) — mirrors the OpenAI-compat handler.
    const contentLength = Number.parseInt(c.req.header('Content-Length') ?? '0', 10)
    if (contentLength > MAX_A2A_BODY_BYTES) {
      return c.json(fail(null, A2A_ERROR_CODES.INVALID_REQUEST, 'request body too large (max 64KB)'), 413)
    }

    let raw: unknown
    try {
      raw = await readJsonBody(c.req.raw)
    } catch (error) {
      if (error instanceof RequestBodyTooLargeError) {
        return c.json(
          fail(null, A2A_ERROR_CODES.INVALID_REQUEST, 'request body too large (max 64KB)'),
          413,
        )
      }
      return c.json(fail(null, A2A_ERROR_CODES.PARSE_ERROR, 'invalid JSON'), 400)
    }
    const parsed = parseEnvelope(raw)
    if ('code' in parsed) {
      return c.json(fail(parsed.id, parsed.code, parsed.message), 400)
    }

    switch (parsed.method) {
      case 'message/send':
      case 'message/stream':
        return handleMessage(c, slug, parsed, ctx)
      case 'tasks/get':
        return handleTasksGet(c, parsed, ctx)
      case 'tasks/cancel':
        return handleTasksCancel(c, parsed, ctx)
      case 'tasks/resubscribe':
        return handleTasksResubscribe(c, parsed, ctx)
      case 'tasks/pushNotificationConfig/set':
        return handlePushConfig(c, parsed, ctx, setPushConfig)
      case 'tasks/pushNotificationConfig/get':
        return handlePushConfig(c, parsed, ctx, getPushConfig)
      case 'tasks/pushNotificationConfig/list':
        return handlePushConfig(c, parsed, ctx, listPushConfigs)
      case 'tasks/pushNotificationConfig/delete':
        return handlePushConfig(c, parsed, ctx, deletePushConfig)
      default:
        return c.json(
          fail(parsed.id, A2A_ERROR_CODES.METHOD_NOT_FOUND, `unknown method '${parsed.method}'`),
        )
    }
  }

  return { handleAgentCard, handleJsonRpc }
}

async function handleMessage(
  c: Context,
  slug: string,
  req: JSONRPCRequest,
  ctx: A2AContext,
): Promise<Response> {
  const guard = await guardMessageRequest(c, slug, req, ctx)
  if (guard instanceof Response) return guard
  const { authz, task } = guard
  if (authz.mppChargeOperation) c.header('Payment-Receipt', authz.mppChargeOperation.receipt)
  if (authz.paymentRecoveryId) c.header('X-Payment-Operation-Id', authz.paymentRecoveryId)
  return executeMessage(c, req, ctx, authz, task)
}

// ── Shared message-send setup (auth + task allocation) ────────────────────

interface GuardSuccess {
  authz: AuthorizedRequest
  task: Task
}

async function guardMessageRequest(
  c: Context,
  slug: string,
  req: JSONRPCRequest,
  ctx: A2AContext,
): Promise<GuardSuccess | Response> {
  const params = req.params as MessageSendParams | undefined
  if (!params || !params.message) {
    return c.json(fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, 'params.message required'))
  }
  const extracted = extractTextFromMessage(params.message)
  if ('error' in extracted) {
    return c.json(fail(req.id, extracted.error.code, extracted.error.message))
  }

  let billingMessages: ChatMessage[] = [{ role: 'user', content: extracted.text }]
  let knownTaskContextId: string | undefined
  if (typeof params.message.taskId === 'string') {
    const storedForQuote = await loadTask(c, req, ctx, params.message.taskId)
    if (storedForQuote instanceof Response) return storedForQuote
    const quotedTask = await recoverTask(storedForQuote, ctx, slug)
    if (quotedTask.status.state === 'input-required') {
      billingMessages = [
        ...taskHistoryAsChatMessages(quotedTask),
        { role: 'user', content: extracted.text },
      ]
    }
    knownTaskContextId = quotedTask.contextId
  }

  const messageContextId = typeof params.message.contextId === 'string'
    ? params.message.contextId
    : undefined
  const requestedThreadId = ctx.config.conversationMode === 'thread'
    ? knownTaskContextId ?? messageContextId
    : undefined

  const guard = await authenticateAndGuard(
    c,
    slug,
    billingMessages,
    ctx.config,
    ctx.state,
    undefined,
    requestedThreadId,
  )
  if (guard instanceof Response) return guard
  const authz = guard
  // The provider session receives only the new turn. The quote above covers
  // every retained message and the configured hidden provider context.
  authz.userMessage = extracted.text

  // Multi-turn continuation: if the caller addressed an existing task that is
  // currently in `input-required`, append the new message and reserve it as
  // `submitted`. The handler transitions it to `working` only after payment
  // succeeds, so cancellation during payment cannot start sandbox work.
  // A supplied taskId must identify an existing task. Only `input-required`
  // tasks accept a follow-up message.
  if (typeof params.message.taskId === 'string') {
    const storedExisting = await loadTask(c, req, ctx, params.message.taskId)
    if (storedExisting instanceof Response) return storedExisting
    const existing = await recoverTask(storedExisting, ctx, slug)
    if (existing.status.state !== 'input-required') {
      return c.json(
        fail(
          req.id,
          A2A_ERROR_CODES.UNSUPPORTED_OPERATION,
          `task '${existing.id}' is in state '${existing.status.state}'; only 'input-required' tasks accept follow-up messages`,
        ),
      )
    }
    const appendedMessage: Message = {
      ...params.message,
      taskId: existing.id,
      contextId: existing.contextId,
    }
    const continued: Task = {
      ...existing,
      status: { state: 'submitted', timestamp: nowIso() },
      history: [...(existing.history ?? []), appendedMessage],
      metadata: withTaskSubmission(existing.metadata, authz),
    }
    if (!await compareAndSetTask(ctx.taskStore, existing, continued)) {
      return c.json(
        fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, `task '${existing.id}' changed before continuation`),
      )
    }
    const claimedTask = await claimTaskPayment(c, req, continued, authz, ctx, existing)
    if (claimedTask instanceof Response) return claimedTask
    return { authz, task: claimedTask }
  }

  const taskId = `task_${cryptoRandomId()}`
  const contextId = knownTaskContextId ?? (
    ctx.config.conversationMode === 'thread'
      ? authz.threadId ?? `ctx_${cryptoRandomId()}`
      : messageContextId ?? `ctx_${cryptoRandomId()}`
  )
  const initialMessage = {
    ...params.message,
    taskId,
    contextId,
  }
  const task: Task = {
    kind: 'task',
    id: taskId,
    contextId,
    status: { state: 'submitted', timestamp: nowIso() },
    history: [initialMessage],
    metadata: withTaskSubmission(withTaskOrigin(undefined, authz.agent), authz),
  }
  if (!await createTask(ctx.taskStore, task)) {
    return c.json(
      fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, `task '${task.id}' already exists`),
    )
  }
  const claimedTask = await claimTaskPayment(c, req, task, authz, ctx)
  if (claimedTask instanceof Response) return claimedTask
  return { authz, task: claimedTask }
}

async function claimTaskPayment(
  c: Context,
  req: JSONRPCRequest,
  task: Task,
  authz: AuthorizedRequest,
  ctx: A2AContext,
  paymentFailureTask?: Task,
): Promise<Response | Task> {
  let paymentTask = task
  try {
    await claimPayment(authz, ctx.config, ctx.state, {
      onRecoveryPrepared: async (recoveryId) => {
        paymentTask = await attachPaymentRecoveryMarker(
          ctx.taskStore,
          paymentTask,
          recoveryId,
        )
      },
    })
  } catch (claimError) {
    const apiKeyFailure = apiKeyClaimFailureResponse(c, req, authz, claimError)
    if (apiKeyFailure && !paymentFailureTask) {
      // This task id has not left the request yet, and API-key admission owns
      // no payment recovery state. Do not retain one task per rejected call.
      await ctx.taskStore.delete(task.id)
      return apiKeyFailure
    }
    let recoveryTask = paymentTask
    try {
      recoveryTask = await retainPaymentRecoveryMarker(
        ctx.taskStore,
        paymentTask,
        authz.paymentRecoveryId,
      )
    } catch (error) {
      console.error(
        `[a2a] failed to attach payment recovery to ${task.id}:`,
        errorText(error),
      )
    }
    const releasedTask = await releaseTaskPayment(
      authz,
      recoveryTask,
      ctx,
      'payment authorization failed',
      false,
    )
    const cleanedReleasedTask = clearTaskSubmission(releasedTask)
    const hasReleaseRecord = hasPaymentReleaseRecovery(cleanedReleasedTask)
    const failed = hasReleaseRecord
      ? isTerminal(cleanedReleasedTask.status.state)
        ? cleanedReleasedTask
        : withStatus(cleanedReleasedTask, 'failed')
      : paymentFailureTask
        ? preservePaymentRecoveryMarker(paymentFailureTask, cleanedReleasedTask)
        : isTerminal(cleanedReleasedTask.status.state)
          ? cleanedReleasedTask
          : withStatus(cleanedReleasedTask, 'failed')
    try {
      if (await compareAndSetTask(ctx.taskStore, releasedTask, failed) && isTerminal(failed.status.state)) {
        await ctx.deliverPush(failed)
      }
    } catch (taskError) {
      console.error(
        `[a2a] failed to persist payment-failed task ${task.id}:`,
        errorText(taskError),
      )
    }
    if (apiKeyFailure) return apiKeyFailure
    return c.json(fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, 'Payment authorization failed'))
  }

  const current = await ctx.taskStore.get(task.id)
  if (current && JSON.stringify(current) === JSON.stringify(paymentTask)) {
    return paymentTask
  }
  {
    const changedTask = current ?? paymentTask
    let recoveryTask = changedTask
    try {
      recoveryTask = await retainPaymentRecoveryMarker(
        ctx.taskStore,
        changedTask,
        authz.paymentRecoveryId,
      )
    } catch (error) {
      console.error(
        `[a2a] failed to retain payment recovery after task race for ${task.id}:`,
        errorText(error),
      )
    }
    const released = await releaseTaskPayment(
      authz,
      recoveryTask,
      ctx,
      'A2A task changed during payment confirmation',
      false,
    )
    if (released.status.state === 'canceled') return c.json(ok(req.id, released))
    return c.json(
      fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, `task '${task.id}' changed during payment confirmation`),
    )
  }
}

function apiKeyClaimFailureResponse(
  c: Context,
  req: JSONRPCRequest,
  authz: AuthorizedRequest,
  error: unknown,
): Response | undefined {
  if (error instanceof ApiKeyRequestLimitExceededError) {
    const resetAt = error.claim.reason === 'daily'
      ? error.claim.dailyResetAt
      : error.claim.minuteResetAt
    const retryAfterSeconds = Math.max(1, Math.ceil((resetAt - Date.now()) / 1_000))
    return c.json(
      fail(
        req.id,
        A2A_ERROR_CODES.INTERNAL_ERROR,
        `API key ${error.claim.reason} request limit exceeded`,
      ),
      {
        status: 429,
        headers: {
          'Retry-After': String(retryAfterSeconds),
          'X-Request-Id': authz.requestId,
          'X-RateLimit-Remaining': String(error.claim.minuteRemaining),
          'X-RateLimit-Daily-Remaining': String(error.claim.dailyRemaining),
        },
      },
    )
  }
  if (error instanceof ApiKeyRequestClaimUnavailableError) {
    return c.json(
      fail(req.id, A2A_ERROR_CODES.INTERNAL_ERROR, 'API key request limits are unavailable'),
      { status: 503, headers: { 'X-Request-Id': authz.requestId } },
    )
  }
  return undefined
}

// ── Helpers ───────────────────────────────────────────────────────────────

function taskHistoryAsChatMessages(task: Task): ChatMessage[] {
  return (task.history ?? []).flatMap((message) => {
    const extracted = extractTextFromMessage(message)
    if ('error' in extracted) return []
    return [{
      role: message.role === 'agent' ? 'assistant' : 'user',
      content: extracted.text,
    }]
  })
}

async function createTask(taskStore: TaskStore, task: Task): Promise<boolean> {
  if (!taskStore.createIfAbsent) {
    throw new Error('A2A task store does not provide createIfAbsent')
  }
  return taskStore.createIfAbsent(task)
}
function requireAtomicTaskStore(taskStore: TaskStore): TaskStore {
  if (
    typeof taskStore.createIfAbsent !== 'function' ||
    typeof taskStore.compareAndSet !== 'function' ||
    typeof taskStore.compareAndSetExecution !== 'function'
  ) throw new Error(
    'A2A production task store must implement createIfAbsent, compareAndSet, and compareAndSetExecution',
  )
  return taskStore
}

async function readJsonBody(request: Request): Promise<unknown> {
  if (!request.body) return await request.json()
  const reader = request.body.getReader()
  const chunks: Uint8Array[] = []
  let total = 0
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      if (value) {
        total += value.byteLength
        if (total > MAX_A2A_BODY_BYTES) {
          await reader.cancel().catch(() => undefined)
          throw new RequestBodyTooLargeError('request body too large')
        }
        chunks.push(value)
      }
    }
  } finally {
    reader.releaseLock()
  }
  const body = new Uint8Array(total)
  let offset = 0
  for (const chunk of chunks) {
    body.set(chunk, offset)
    offset += chunk.byteLength
  }
  return JSON.parse(new TextDecoder().decode(body)) as unknown
}
