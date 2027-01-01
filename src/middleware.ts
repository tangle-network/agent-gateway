import { type Context, Hono } from 'hono'

import { createA2AHandlers } from './a2a/handler'
import { InMemoryTaskStore } from './a2a/task-store'
import { ApiKeyBudgetUnsupportedError } from './api-key-budget'
import { chatCompletion, completionUsage, followCaller, streamAnswer } from './chat-answer'
import { isChatMessageArray } from './chat-input'
import { claimFailure } from './claim-failure'
import {
  type AuthorizedRequest,
  authenticateAndGuard,
  beginPaymentExecution,
  markPaymentExecutionStarted,
  renewPaymentExecution,
  claimPayment,
  buildGatewaySandboxContext,
  dispatchSandboxStreamRich,
  settleAndRecord,
} from './dispatch'
import { errorText } from './error-text'
import { prepareGateway } from './gateway-state'
import { BodyTooLargeError, readJsonBody } from './json-body'
import { type GatewayObserver, generateRequestId } from './observer'
import { paymentMethods } from './payment-methods'
import { paymentHeaders, releaseFailedRun, reportRunError } from './run-failure'
import type {
  ChatCompletion,
  ChatCompletionRequest,
  CreateAgentGatewayConfig,
  GatewayConfig,
  SandboxUsageReceipt,
} from './types'

const MAX_CHAT_BODY_BYTES = 64 * 1024

/**
 * Create a Hono router that serves the agent gateway.
 *
 * Mount at any path:
 *   app.route('/v1/agents', createAgentGateway(config))
 *
 * Exposes:
 *   GET  /:slug/chat/completions  — agent discovery metadata (Tangle-native shape)
 *   POST /:slug/chat/completions  — OpenAI-compatible chat endpoint (paid)
 */
export function createAgentGateway(inputConfig: CreateAgentGatewayConfig) {
  const { config, state } = prepareGateway(inputConfig)
  const a2aConfig = config.a2a === false ? undefined : config.a2a
  const gw = new Hono()
  const obs: GatewayObserver | undefined = state.obs

  // --- Discovery endpoint (no auth) ---

  gw.get('/:slug/chat/completions', async (c) => {
    const slug = c.req.param('slug')
    const agent = await config.resolveAgent(slug)
    if (!agent || !agent.enabled) return c.json({ error: 'Agent not found or not published' }, 404)

    return c.json({
      slug: agent.slug,
      pricing: {
        per_token_usd: agent.pricePerTokenUsd,
        currency: 'USD',
        platform_fee_percent: agent.platformFeePercent,
      },
      hosting: {
        mode: agent.sandboxEndpoint ? 'sovereign' : 'centralized',
        endpoint: agent.sandboxEndpoint ?? config.baseUrl ?? 'tangle.tools',
      },
      payment_methods: paymentMethods(config),
      capabilities: ['chat.completions', 'streaming'],
      openai_compatible: true,
    })
  })

  // --- Chat completions endpoint (paid) ---

  gw.post('/:slug/chat/completions', async (c) => {
    const slug = c.req.param('slug')

    let input: unknown
    try {
      input = await readJsonBody(c.req, MAX_CHAT_BODY_BYTES)
    } catch (error) {
      if (!(error instanceof BodyTooLargeError)) {
        return c.json({ error: { message: 'Invalid JSON', type: 'invalid_request' } }, 400)
      }
      await obs?.onBodyTooLarge?.(
        { requestId: generateRequestId(), agentSlug: slug, startMs: Date.now() },
        error.bytes,
      )
      return c.json({ error: { message: 'Request body too large (max 64KB)', type: 'invalid_request' } }, 413)
    }
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      return c.json({ error: { message: 'JSON object required', type: 'invalid_request' } }, 400)
    }
    const body = input as Partial<ChatCompletionRequest>
    if (!isChatMessageArray(body.messages)) {
      return c.json(
        {
          error: {
            message: 'messages must be a non-empty array of role/content objects',
            type: 'invalid_request',
          },
        },
        400,
      )
    }
    if (body.stream !== undefined && typeof body.stream !== 'boolean') {
      return c.json({ error: { message: 'stream must be a boolean', type: 'invalid_request' } }, 400)
    }

    const guard = await authenticateAndGuard(
      c,
      slug,
      body.messages,
      config,
      state,
      body.max_tokens,
    )
    if (guard instanceof Response) return guard
    const authz = guard
    try {
      await claimPayment(authz, config, state)
    } catch (error) {
      return claimFailure(c, authz, config, obs, error)
    }

    return answerChat(c, authz, config, obs, body.stream === true)
  })

  // --- A2A protocol surface (Google Agent-to-Agent, JSON-RPC 2.0 + AgentCard) ---
  // Mounted alongside the OpenAI-compat routes so a single agent speaks both.
  // Both surfaces share authenticateAndGuard + dispatchSandboxStream +
  // settleAndRecord, so every security and billing guarantee applies uniformly
  // regardless of which protocol the caller used.
  if (config.a2a !== false) {
    const pushStore = a2aConfig?.pushStore
    try {
      // Do not create process-local state for production A2A.
      if (!config.x402.demoMode && !a2aConfig?.taskStore) {
        throw new Error('A2A production requires an explicitly configured atomic task store')
      }
      const taskStore = a2aConfig?.taskStore ?? new InMemoryTaskStore()
      const a2a = createA2AHandlers({ config, state, taskStore, pushStore })
      gw.get('/:slug/.well-known/agent.json', a2a.handleAgentCard)
      gw.post('/:slug', a2a.handleJsonRpc)
    } catch (error) {
      // A missing or older custom store must not take down the OpenAI surface.
      // Keep A2A unavailable until its owner supplies atomic methods.
      console.error(
        '[agent-gateway] A2A is unavailable until its task store is configured with atomic methods:',
        errorText(error),
      )
      const unavailable = (c: Context) => c.json(
        { error: 'A2A task persistence is not configured for concurrent workers' },
        503,
      )
      gw.get('/:slug/.well-known/agent.json', unavailable)
      gw.post('/:slug', unavailable)
    }
  }

  return gw
}

// Consumers that bind the gateway through a package boundary can fail closed
// when an old binary ignores the version 2 operation contract.
Object.assign(createAgentGateway, { paymentProtocolVersion: 2 as const })

/** Public package-boundary version marker for durable payment operations. */
export namespace createAgentGateway {
  export const paymentProtocolVersion = 2 as const
}

/** Run one paid chat turn and settle it. When this throws, the payment is given back and the observer knows. */
async function runChatTurn(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  obs: GatewayObserver | undefined,
  signal: AbortSignal,
  onText?: (delta: string) => void,
): Promise<{ text: string; usage: SandboxUsageReceipt }> {
  let text = ''
  let usage: SandboxUsageReceipt | undefined
  let workObserved = false
  const say = (delta: string) => {
    text += delta
    onText?.(delta)
  }
  try {
    for await (const event of dispatchSandboxStreamRich(
      authz.agent,
      authz.userMessage,
      authz.consumerId,
      config,
      signal,
      authz.threadId,
      authz.maxOutputTokens,
      () => beginPaymentExecution(authz, config),
      authz.paymentOperation !== undefined || authz.mppChargeOperation !== undefined,
      async () => {
        if (authz.paymentRecoveryId) workObserved = true
        await markPaymentExecutionStarted(authz, config)
      },
      authz.executionBudget.maxInputTokens,
      () => renewPaymentExecution(authz, config),
      buildGatewaySandboxContext(authz),
    )) {
      if (event.kind === 'usage') {
        usage = event.usage
        continue
      }
      workObserved = true
      if (event.kind === 'text') {
        say(event.delta)
      } else if (event.kind === 'input-required') {
        const prompt = event.prompt?.trim() || 'Additional input is required.'
        say(text ? `\n\n${prompt}` : prompt)
      }
    }
    if (!usage) throw new Error('sandbox did not provide a usage receipt')
    await settleAndRecord(authz.agent, authz, usage, config, obs)
    return { text, usage }
  } catch (error) {
    await reportRunError(obs, authz, error)
    await releaseFailedRun(authz, config, error, workObserved, usage)
    throw error
  }
}

/** Answer one paid chat request, whole or as a stream. */
async function answerChat(
  c: Context,
  authz: AuthorizedRequest,
  config: GatewayConfig,
  obs: GatewayObserver | undefined,
  stream: boolean,
): Promise<Response> {
  const caller = followCaller(c.req.raw, config)
  const completion = chatCompletion(`chatcmpl-${authz.requestId}`, authz.agent.slug)

  if (!stream) {
    try {
      const { text, usage } = await runChatTurn(authz, config, obs, caller.signal)
      return c.json(
        { ...completion.whole(text), usage: completionUsage(usage) } satisfies ChatCompletion,
        { headers: completionHeaders(authz, true) },
      )
    } catch (error) {
      return c.json(failureBody(error), {
        status: error instanceof ApiKeyBudgetUnsupportedError ? 503 : 500,
        headers: completionHeaders(authz, false),
      })
    } finally {
      caller.release()
    }
  }

  return streamAnswer(config, caller, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    ...completionHeaders(authz, false),
  }, async (send) => {
    send(completion.chunk({ role: 'assistant' }))
    try {
      await runChatTurn(authz, config, obs, caller.signal, (content) => send(completion.chunk({ content })))
      send(completion.chunk({}, 'stop'))
      send('[DONE]')
    } catch (error) {
      if (!caller.signal.aborted) send(failureBody(error))
    }
  })
}

function failureBody(error: unknown) {
  const message = errorText(error)
  return {
    error: {
      // Never expose stack traces or absolute paths from sandbox internals.
      message: message.includes('/') || message.includes('\\') ? 'Internal agent error' : message,
      type: 'server_error',
      ...(error instanceof ApiKeyBudgetUnsupportedError ? { code: error.code } : {}),
    },
  }
}

function completionHeaders(authz: AuthorizedRequest, paymentSettled: boolean): Record<string, string> {
  const { agent, paymentMethod, rateLimitRemaining } = authz
  return {
    'X-Request-Id': authz.requestId,
    'X-Agent-Slug': agent.slug,
    'X-Agent-Hosting': agent.sandboxEndpoint ? 'sovereign' : 'centralized',
    ...(authz.threadId ? { 'X-Tangle-Thread-Id': authz.threadId } : {}),
    'X-Payment-Method': paymentMethod,
    'X-Payment-Settled': paymentSettled
      ? 'true'
      : paymentMethod === 'x402' || authz.paymentOperation ? 'pending' : 'true',
    ...paymentHeaders(authz),
    ...(rateLimitRemaining !== undefined ? { 'X-RateLimit-Remaining': String(rateLimitRemaining) } : {}),
  }
}
