import { type Context, Hono } from 'hono'

import { chatCompletion, completionUsage, followCaller, streamAnswer } from './chat-answer'
import { claimFailure } from './claim-failure'
import {
  type AuthorizedRequest,
  authenticateAndGuard,
  beginPaymentExecution,
  claimPayment,
  markPaymentExecutionStarted,
  releasePayment,
  renewPaymentExecution,
  settleAndRecord,
} from './dispatch'
import { errorText } from './error-text'
import { prepareGateway } from './gateway-state'
import { type HostChat, readChat, readJson } from './host-chat'
import type { HostAgent, HostGatewayConfig, HostTurn, HostTurnEvent } from './host-types'
import { paymentMethods } from './payment-methods'
import { GatewayRefusal } from './refusal'
import { logReleaseFailure } from './request-log'
import { paymentHeaders, releaseFailedRun, reportRunError } from './run-failure'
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

    const caller = followCaller(c.req.raw, config)
    let accepted = false
    let replayed = false
    const failed = async (error: unknown) => {
      if (!(error instanceof GatewayRefusal)) {
        console.error(`[agent-gateway] turn failed for ${authz.requestId}:`, errorText(error))
        await reportRunError(state.obs, authz, error)
      }
      // A host that refuses says that nothing ran. A replayed turn has already given its payment back.
      if (!replayed) await (!accepted && error instanceof GatewayRefusal
        ? logReleaseFailure(authz, releasePayment(authz, config, error.message, true))
        : releaseFailedRun(authz, config, error, accepted))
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
        stream: chat.stream, signal: caller.signal,
      })
      accepted = true
      if (turn.replayed === undefined && costs(authz, config)) throw new Error('openTurn must say whether a turn that costs money was replayed.')
      if (turn.replayed) {
        replayed = true
        await logReleaseFailure(authz, releasePayment(authz, config, 'The turn was already answered for an earlier request.', true))
      }
    } catch (error) {
      caller.release()
      return refusalResponse(await failed(error), known)
    }

    const headers = {
      ...answerHeaders, ...known,
      'X-Agent-Slug': agent.slug,
      'X-Tangle-Thread-Id': turn.threadId,
      'X-Tangle-Turn-Id': turnId,
      ...(turn.url ? { Location: turn.url } : {}),
      ...paymentHeaders(authz),
      ...turn.headers,
    }
    const completion = chatCompletion('chatcmpl-' + turnId, agent.slug)
    const saved = { thread_id: turn.threadId, turn_id: turnId, ...(turn.url ? { url: turn.url } : {}) }
    const usageOf = (finish: Finish) => finish.usage && { usage: completionUsage(finish.usage) }

    if (!chat.stream) {
      let text = ''
      try {
        const finish = await runTurn(authz, config, turn, (delta) => { text += delta })
        return Response.json({ ...completion.whole(text, finish.reason), ...usageOf(finish), ...finish.fields, ...saved }, { headers })
      } catch (error) {
        return refusalResponse(await failed(error), headers)
      } finally {
        caller.release()
      }
    }

    return streamAnswer(config, caller, { ...headers, 'Content-Type': 'text/event-stream; charset=utf-8' }, async (send) => {
      try {
        send(completion.chunk({ role: 'assistant', content: '' }))
        const finish = await runTurn(authz, config, turn, (content) => send(completion.chunk({ content })))
        send({ ...completion.chunk({}, finish.reason ?? 'stop'), ...finish.fields, ...saved })
        const usage = usageOf(finish)
        if (chat.includeUsage && usage) send({ ...completion.chunk({}), choices: [], ...usage })
        send('[DONE]')
      } catch (error) {
        send({ ...(await failed(error)).body(), ...saved })
      }
    })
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
    answer(c, c.req.param('slug'), readChat(await readJson(c.req, maxBodyBytes))))
  gateway.post('/chat/completions', async (c) => {
    const chat = readChat(await readJson(c.req, maxBodyBytes))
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
