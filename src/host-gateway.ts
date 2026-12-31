import { type Context, Hono } from 'hono'

import { claimFailure } from './claim-failure'
import {
  type AuthorizedRequest,
  authenticateAndGuard,
  beginPaymentExecution,
  claimPayment,
  markPaymentExecutionStarted,
  releasePayment,
  releasePaymentAfterFailure,
  renewPaymentExecution,
  settleAndRecord,
} from './dispatch'
import { prepareGateway } from './gateway-state'
import { type HostChat, readChat, readJson } from './host-chat'
import type { HostAgent, HostGatewayConfig, HostTurn, HostTurnEvent } from './host-types'
import type { RequestContext } from './observer'
import { paymentMethods } from './payment-methods'
import { GatewayRefusal } from './refusal'
import type { AgentMeta, ApiKeyInfo, CreateAgentGatewayConfig, GatewayConfig } from './types'

const answerHeaders = { 'Cache-Control': 'private, no-store', 'X-Should-Retry': 'false' }
const defaultBodyBytes = 128 * 1024
const threadPattern = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$/

type Finish = Extract<HostTurnEvent, { type: 'finish' }>

const refusalResponse = (refusal: GatewayRefusal, headers: Record<string, string> = {}) =>
  Response.json(refusal.body(), { status: refusal.status, headers: { ...answerHeaders, ...headers, ...refusal.headers } })

const notFound = () => new GatewayRefusal(404, 'agent_not_found', 'No agent answers at this address.')

/** What the caller may read of a failure the host did not word. */
function worded(error: unknown): GatewayRefusal {
  return error instanceof GatewayRefusal ? error : new GatewayRefusal(500, 'agent_error', 'The agent could not answer. Try again later.')
}

function metaOf(agent: HostAgent): AgentMeta {
  return {
    id: agent.id, ownerId: agent.ownerId, slug: agent.slug, enabled: true,
    pricePerTokenUsd: agent.pricePerTokenUsd ?? 0, platformFeePercent: agent.platformFeePercent ?? 0,
    sandboxEndpoint: null, remoteSandboxId: null, remoteBearerToken: null,
  }
}

/** Whether this request must end with a usage receipt, because money depends on it. */
const owes = (authz: AuthorizedRequest) => authz.paymentMethod !== 'apikey' || authz.apiKeyReservedCents !== undefined

/** Whether a turn can cost its caller anything here. */
const costs = (authz: AuthorizedRequest, config: GatewayConfig) =>
  owes(authz) || authz.agent.pricePerTokenUsd > 0 || config.settlePayment !== undefined

/** One turn's events, with its payment kept and settled around them. One that an earlier request pays for settles nothing. */
async function runTurn(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  turn: HostTurn,
  onText: (delta: string) => void,
): Promise<Finish> {
  const lease = authz.paymentRecoveryId && !turn.replayed
    ? setInterval(() => { void renewPaymentExecution(authz, config).catch(() => undefined) }, 5_000)
    : undefined
  try {
    for await (const event of turn.events) {
      if (event.type === 'text') { if (event.delta) onText(event.delta) }
      else if (event.type === 'finish') {
        if (turn.replayed) return event
        if (event.usage) await settleAndRecord(authz.agent, authz, event.usage, config, config.observer)
        else if (owes(authz)) throw new Error('A paid turn ended without its usage.')
        return event
      }
    }
    throw new Error('The turn ended without saying how.')
  } finally {
    clearInterval(lease)
  }
}

/**
 * One gateway for agents whose host saves and runs every turn itself, such as a chat product. Mount it at `/v1`:
 *
 *   GET  /agents/:slug                    the agent's public description, also at its chat address
 *   POST /agents/:slug/chat/completions   one message, answered whole or as a stream
 *   GET  /models, /models/:slug           the agents a key can ask
 *   POST /chat/completions                the same, with the agent named in `model`
 *
 * Keys, limits, access, usage and payment work as in `createAgentGateway`. The host keeps the conversation.
 */
export function createHostGateway(input: HostGatewayConfig) {
  const { resolveAgent, listAgents, openTurn, maxBodyBytes = defaultBodyBytes, ...rest } = input
  if (typeof openTurn !== 'function') throw new Error('createHostGateway: openTurn must be a function')
  const { config, state } = prepareGateway({
    ...rest,
    a2a: false,
    maxMessageLength: Number.MAX_SAFE_INTEGER,
    resolveAgent: async () => null,
    getSandbox: async () => { throw new Error('A host gateway runs no sandbox.') },
  } as CreateAgentGatewayConfig)
  const keyOnly = paymentMethods(config).every((method) => method.type === 'api_key')

  /** The verified key, or null when the caller brings a payment, or nothing where a payment would do. */
  async function keyOf(request: Request, optional: boolean): Promise<ApiKeyInfo | null> {
    const authorization = request.headers.get('authorization') ?? ''
    const bearer = /^Bearer /i.test(authorization)
    if (!bearer && (optional || !keyOnly)) return null
    const verified = config.verifyApiKey?.(authorization)
    // A description is for everybody, so a key that is no good here reads what no key reads.
    const key = optional ? await verified?.catch(() => null) : await verified
    if (key || optional) return key ?? null
    throw new GatewayRefusal(401, bearer ? 'invalid_api_key' : 'missing_api_key', bearer
      ? 'This API key is not valid here.' : 'Send your API key as a bearer token.')
  }

  async function answer(c: Context, slug: string, chat: HostChat): Promise<Response> {
    const key = await keyOf(c.req.raw, false)
    const agent = await resolveAgent(slug, key)
    if (!agent) throw notFound()
    const threadId = c.req.header('X-Tangle-Thread-Id')?.trim() || undefined
    if (threadId && !threadPattern.test(threadId)) throw new GatewayRefusal(400, 'invalid_thread', 'X-Tangle-Thread-Id is not a conversation.')

    const authz = await authenticateAndGuard(c, slug, [{ role: 'user', content: chat.message }, ...chat.history,
      ...(chat.instructions ? [{ role: 'user' as const, content: chat.instructions }] : [])], {
      ...config,
      // The conversation is the host's, so its own checks and its input bound read which one is meant.
      ...(threadId ? {
        authorizeConsumer: (meta, caller) => config.authorizeConsumer(meta, { ...caller, threadId }),
        ...(config.inputTokenBound ? { inputTokenBound: (input) => config.inputTokenBound!({ ...input, threadId }) } : {}),
      } satisfies Partial<GatewayConfig> : {}),
      resolveAgent: async () => metaOf(agent),
      ...(key ? { verifyApiKey: async () => key } : {}),
    }, state, chat.maxOutputTokens && Math.min(chat.maxOutputTokens, state.maxOutputTokens))
    if (authz instanceof Response) return authz
    try {
      await claimPayment(authz, config, state)
    } catch (error) {
      return claimFailure(c, authz, config, state.obs, error)
    }

    const ctx: RequestContext = { requestId: authz.requestId, agentSlug: agent.slug, startMs: authz.startMs }
    const hangUp = new AbortController()
    const stopWithCaller = !config.continueOnDisconnect
    const onAbort = () => hangUp.abort()
    if (stopWithCaller) {
      if (c.req.raw.signal.aborted) hangUp.abort()
      else c.req.raw.signal.addEventListener('abort', onAbort, { once: true })
    }
    let accepted = false
    let replayed = false
    const failed = async (error: unknown) => {
      if (!(error instanceof GatewayRefusal)) {
        console.error(`[agent-gateway] turn failed for ${authz.requestId}:`, error instanceof Error ? error.message : String(error))
        await Promise.resolve(state.obs?.onStreamError?.(ctx, {
          consumerId: authz.consumerId, errorMessage: error instanceof Error ? error.message : String(error),
        })).catch(() => undefined)
      }
      const reason = error instanceof Error ? error.message : String(error)
      // A host that refuses says that nothing ran. A replayed turn has already given its payment back.
      if (!replayed) await (!accepted && error instanceof GatewayRefusal
        ? releasePayment(authz, config, reason, true)
        : releasePaymentAfterFailure(authz, config, reason, accepted))
        .catch((cause) => console.error(`[agent-gateway] payment release failed for ${authz.requestId}:`, cause instanceof Error ? cause.message : String(cause)))
      return worded(error)
    }

    const turnId = c.req.header('Idempotency-Key')?.trim() || crypto.randomUUID()
    const known = { 'X-Request-Id': authz.requestId,
      ...(authz.rateLimitRemaining !== undefined ? { 'X-RateLimit-Remaining': String(authz.rateLimitRemaining) } : {}) }
    let turn: HostTurn
    try {
      await beginPaymentExecution(authz, config)
      await markPaymentExecutionStarted(authz, config)
      turn = await openTurn({
        agent, key, consumerId: authz.consumerId, requestId: authz.requestId, turnId,
        ...(threadId ? { threadId } : {}),
        message: chat.message, history: chat.history,
        ...(chat.instructions !== undefined ? { instructions: chat.instructions } : {}),
        ...(chat.store !== undefined ? { store: chat.store } : {}),
        ...(chat.maxOutputTokens !== undefined || costs(authz, config) ? { maxOutputTokens: authz.maxOutputTokens } : {}),
        stream: chat.stream, signal: hangUp.signal,
      })
      accepted = true
      if (turn.replayed === undefined && costs(authz, config)) throw new Error('openTurn must say whether a turn that costs money was replayed.')
      if (turn.replayed) {
        replayed = true
        await releasePayment(authz, config, 'The turn was already answered for an earlier request.', true)
          .catch((cause) => console.error(`[agent-gateway] payment release failed for ${authz.requestId}:`, cause instanceof Error ? cause.message : String(cause)))
      }
    } catch (error) {
      c.req.raw.signal.removeEventListener('abort', onAbort)
      return refusalResponse(await failed(error), known)
    }

    const headers = {
      ...answerHeaders, ...known,
      'X-Agent-Slug': agent.slug,
      'X-Tangle-Thread-Id': turn.threadId,
      'X-Tangle-Turn-Id': turnId,
      ...(turn.url ? { Location: turn.url } : {}),
      ...(authz.mppChargeOperation ? { 'Payment-Receipt': authz.mppChargeOperation.receipt } : {}),
      ...(authz.paymentRecoveryId ? { 'X-Payment-Operation-Id': authz.paymentRecoveryId } : {}),
      ...turn.headers,
    }
    const id = 'chatcmpl-' + turnId
    const created = Math.floor(Date.now() / 1000)
    const saved = { thread_id: turn.threadId, turn_id: turnId, ...(turn.url ? { url: turn.url } : {}) }
    const usageOf = (finish: Finish) => finish.usage && { usage: {
      prompt_tokens: finish.usage.inputTokens, completion_tokens: finish.usage.outputTokens,
      total_tokens: finish.usage.inputTokens + finish.usage.outputTokens,
    } }

    if (!chat.stream) {
      let text = ''
      try {
        const finish = await runTurn(authz, config, turn, (delta) => { text += delta })
        return Response.json({
          id, object: 'chat.completion', created, model: agent.slug,
          choices: [{ index: 0, message: { role: 'assistant', content: text }, finish_reason: finish.reason ?? 'stop' }],
          ...usageOf(finish), ...finish.fields, ...saved,
        }, { headers })
      } catch (error) {
        return refusalResponse(await failed(error), headers)
      } finally {
        c.req.raw.signal.removeEventListener('abort', onAbort)
      }
    }

    const encoder = new TextEncoder()
    let listening = true
    let ended!: () => void
    const running = new Promise<void>((resolve) => { ended = resolve })
    const stream = new ReadableStream<Uint8Array>({
      async start(controller) {
        const send = (line: string) => { if (listening) controller.enqueue(encoder.encode(line + '\n\n')) }
        const chunk = (delta: Record<string, unknown>, finish: string | null, more?: Record<string, unknown>) => send('data: ' + JSON.stringify({
          id, object: 'chat.completion.chunk', created, model: agent.slug, choices: [{ index: 0, delta, finish_reason: finish }], ...more,
        }))
        const alive = setInterval(() => send(': keep-alive'), 15_000)
        try {
          chunk({ role: 'assistant', content: '' }, null)
          const finish = await runTurn(authz, config, turn, (delta) => chunk({ content: delta }, null))
          chunk({}, finish.reason ?? 'stop', { ...finish.fields, ...saved })
          const usage = usageOf(finish)
          if (chat.includeUsage && usage) send('data: ' + JSON.stringify({ id, object: 'chat.completion.chunk', created, model: agent.slug, choices: [], ...usage }))
          send('data: [DONE]')
        } catch (error) {
          send('data: ' + JSON.stringify({ ...(await failed(error)).body(), ...saved }))
        } finally {
          clearInterval(alive)
          c.req.raw.signal.removeEventListener('abort', onAbort)
          if (listening) { listening = false; controller.close() }
          ended()
        }
      },
      cancel() {
        listening = false
        if (stopWithCaller) hangUp.abort()
      },
    })
    config.continueOnDisconnect?.(running)
    return new Response(stream, { headers: { ...headers, 'Content-Type': 'text/event-stream; charset=utf-8' } })
  }

  const model = (agent: HostAgent) => ({ id: agent.slug, object: 'model', created: 0, owned_by: agent.slug, ...agent.description })
  const gateway = new Hono()
  gateway.onError((error) => {
    if (!(error instanceof GatewayRefusal)) console.error('[agent-gateway] request failed:', error.message)
    return refusalResponse(worded(error))
  })
  const describe = async (c: Context) => {
    const agent = await resolveAgent(c.req.param('slug') ?? '', await keyOf(c.req.raw, true))
    if (!agent) throw notFound()
    return c.json({
      slug: agent.slug, capabilities: ['chat.completions', 'streaming'], openai_compatible: true,
      ...(agent.pricePerTokenUsd ? { pricing: { per_token_usd: agent.pricePerTokenUsd, currency: 'USD', platform_fee_percent: agent.platformFeePercent ?? 0 } } : {}),
      payment_methods: paymentMethods(config).map((method) => method.type === 'api_key' && !config.apiKeyPrefix ? { type: 'api_key' } : method),
      ...agent.description,
    })
  }
  gateway.get('/agents/:slug', describe)
  gateway.get('/agents/:slug/chat/completions', describe)
  gateway.post('/agents/:slug/chat/completions', async (c) =>
    answer(c, c.req.param('slug'), readChat(await readJson(c.req.raw, maxBodyBytes))))
  gateway.post('/chat/completions', async (c) => {
    const chat = readChat(await readJson(c.req.raw, maxBodyBytes))
    if (!chat.model) throw new GatewayRefusal(400, 'unsupported_request', 'Name the agent in model. GET /v1/models lists the ones your key can ask.')
    return answer(c, chat.model, chat)
  })
  if (listAgents) {
    gateway.get('/models', async (c) => {
      const key = await keyOf(c.req.raw, false)
      if (!key) throw new GatewayRefusal(401, 'missing_api_key', 'Send your API key as a bearer token.')
      return c.json({ object: 'list', data: (await listAgents(key)).map(model) }, { headers: answerHeaders })
    })
    gateway.get('/models/:slug', async (c) => {
      const agent = await resolveAgent(c.req.param('slug'), await keyOf(c.req.raw, false))
      if (!agent) throw notFound()
      return c.json(model(agent), { headers: answerHeaders })
    })
  }
  for (const path of ['/agents/:slug', '/agents/:slug/chat/completions', '/chat/completions', '/models', '/models/:slug']) {
    gateway.all(path, () => { throw new GatewayRefusal(405, 'method_not_allowed', 'This method is not supported here.') })
  }
  return gateway
}
