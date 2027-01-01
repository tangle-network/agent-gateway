import type { Context } from 'hono'

import { isChatMessageArray } from './chat-input'
import { mppChallenge, mppMethod, refuse } from './chat-refusal'
import { filterConsumerMessagesStrict } from './filter'
import { type RequestContext, generateRequestId } from './observer'
import type { AuthorizedRequest, GatewayState } from './dispatch-types'
import {
  initialInputQuote,
  resolveAuthorizedInputQuote,
} from './dispatch-input-bound'
import { checkRateLimit } from './rate-limit'
import type { ChatMessage, GatewayConfig } from './types'
import {
  decodeMppCredential,
  defaultVerifyApiKey,
  isApiKeyAuthEnabled,
  isMppAuthEnabled,
  isX402AuthEnabled,
  verifyMppCredential,
  verifyX402,
} from './verify'

function apiKeyPurchaseUrl(config: GatewayConfig, slug: string): string | undefined {
  const configured = config.apiKeyPurchaseUrl
  if (typeof configured === 'function') return configured(slug)
  if (configured !== undefined) return configured
  return config.baseUrl
    ? `${config.baseUrl}/agents/${slug}/api-keys`
    : undefined
}

/**
 * Resolve the agent, then run the full pre-dispatch pipeline: payment +
 * rate-limit + injection filter + user-message extraction + optional
 * `authorizeConsumer` hook. Returns the success record on the happy path
 * or a fully-formed `Response` (402/404/429/400/403) on any short-circuit.
 *
 * Body parsing is the caller's responsibility — different wire formats
 * (OpenAI chat completions vs A2A JSON-RPC) have different envelopes; both
 * still ultimately produce a `ChatMessage[]`.
 * A2A may provide its durable context ID so authorization and adapter access
 * use the same thread identity.
 */
export async function authenticateAndGuard(
  c: Context,
  slug: string,
  messages: ChatMessage[],
  config: GatewayConfig,
  state: GatewayState,
  requestedMaxOutputTokens?: number,
  requestedThreadId?: string,
): Promise<AuthorizedRequest | Response> {
  const startMs = Date.now()
  const requestId = generateRequestId()
  const ctx: RequestContext = { requestId, agentSlug: slug, startMs }
  await state.obs?.onRequestStart?.(ctx)

  const identified = { 'X-Request-Id': requestId }
  const invalid = (message: string, code?: string) =>
    refuse(c, 400, { message, type: 'invalid_request', ...(code ? { code } : {}) }, identified)

  let threadId: string | undefined
  if (config.conversationMode === 'thread') {
    const headerThreadId = c.req.header('X-Tangle-Thread-Id')?.trim()
    const contextThreadId = typeof requestedThreadId === 'string' ? requestedThreadId.trim() : undefined
    if (headerThreadId && contextThreadId && headerThreadId !== contextThreadId) {
      return invalid('Thread identity does not match A2A context')
    }
    const requestedThread = headerThreadId || contextThreadId
    if (requestedThread && !/^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/.test(requestedThread)) {
      return invalid('Invalid X-Tangle-Thread-Id')
    }
    threadId = requestedThread || requestId
  }

  const agent = await config.resolveAgent(slug)
  if (!agent || !agent.enabled) {
    return refuse(c, 404, { message: 'Agent not found', type: 'not_found' }, identified)
  }
  if (!isChatMessageArray(messages)) {
    return invalid('messages must be a non-empty array of role/content objects')
  }

  const maxOutputTokens = requestedMaxOutputTokens ?? state.defaultOutputTokens
  if (
    !Number.isInteger(maxOutputTokens) ||
    maxOutputTokens <= 0 ||
    maxOutputTokens > state.maxOutputTokens
  ) {
    return invalid(`max_tokens must be an integer between 1 and ${state.maxOutputTokens}`, 'invalid_max_tokens')
  }

  // Quote a conservative input bound plus every hidden provider cost before
  // verification. The verifier must remain read-only at this point. A
  // dynamic bound is deliberately deferred until the payer is authorized.
  const { messages: filtered, injectionWarnings } = filterConsumerMessagesStrict(
    messages,
    state.maxLen,
  )
  const userMessages = filtered
    .filter((m) => m.role === 'user')
  // A thread-backed host already owns the persisted history. Send only the
  // new turn to avoid storing the caller's full history as one new user row.
  // Keep the historical concatenation for the default consumer session.
  const userMessage = config.conversationMode === 'thread'
    ? userMessages[userMessages.length - 1]?.content ?? ''
    : userMessages.map((m) => m.content).join('\n\n')
  if (!userMessage) return invalid('No user message provided')

  const quoted = { agent, messages: filtered, maxOutputTokens }
  const initialQuote = initialInputQuote(c, config, state, quoted)
  if (initialQuote instanceof Response) return initialQuote

  const caller = await identifyCaller(c, slug, config, state, ctx, maxOutputTokens, initialQuote.requiredPaymentAmount)
  if (caller instanceof Response) return caller
  const { consumerId, paymentMethod, keyInfo } = caller

  // Rate limit.
  const effectiveRateLimit = keyInfo?.rateLimitPerMinute
    ? { limit: keyInfo.rateLimitPerMinute, windowSeconds: 60 }
    : state.globalRateLimit
  const rl = await checkRateLimit(consumerId, effectiveRateLimit, state.rateLimitStore)
  if (!rl.allowed) {
    const retryAfterSeconds = rl.retryAfterSeconds ?? 60
    await state.obs?.onRateLimited?.(ctx, { consumerId, retryAfterSeconds })
    return refuse(c, 429, {
      message: 'Rate limit exceeded',
      type: 'rate_limit_error',
      retry_after: rl.retryAfterSeconds,
    }, { 'Retry-After': String(retryAfterSeconds), ...identified })
  }

  // Reject or report injection only after authentication so observer events
  // retain the authenticated consumer identity.
  if (injectionWarnings.length > 0) {
    await state.obs?.onInjectionDetected?.(ctx, {
      consumerId,
      patterns: injectionWarnings,
      blocked: !!config.blockInjection,
    })
    if (config.blockInjection) {
      return refuse(c, 400, {
        message: 'Request rejected: potential prompt injection detected',
        type: 'content_policy_violation',
      }, identified)
    }
  }

  const decision = await config.authorizeConsumer(agent, {
    method: paymentMethod,
    consumerId,
    keyId: keyInfo?.keyId,
    ownerId: keyInfo?.ownerId,
    requestId,
    ...(threadId ? { threadId } : {}),
  })
  if (decision?.allow !== true) {
    return refuse(c, 403, {
      message: decision?.allow === false ? decision.reason : 'Invalid consumer authorization decision',
      type: 'authorization_denied',
      code: decision?.allow === false ? decision.code : 'invalid_authorization_decision',
    }, identified)
  }

  const authorizedQuote = await resolveAuthorizedInputQuote(
    c,
    config,
    state,
    { ...quoted, ...caller, requestId, threadId },
    initialQuote,
  )
  if (authorizedQuote instanceof Response) return authorizedQuote

  return {
    agent,
    ...caller,
    userMessage,
    rateLimitRemaining: rl.remaining,
    requestId,
    messages: filtered,
    ...(threadId ? { threadId } : {}),
    startMs,
    maxOutputTokens,
    executionBudget: authorizedQuote.executionBudget,
    requiredPaymentAmount: authorizedQuote.requiredPaymentAmount,
  }
}

/** Who a request comes from and how it pays, as its headers prove. */
export type Caller = Pick<
  AuthorizedRequest,
  | 'consumerId'
  | 'paymentMethod'
  | 'keyInfo'
  | 'paymentPayload'
  | 'paymentNonceKey'
  | 'mppMethod'
  | 'mppCredential'
  | 'mppPaymentIdentity'
>

/** Check the payment or the API key of a request. Nothing is claimed or spent yet. */
async function identifyCaller(
  c: Context,
  slug: string,
  config: GatewayConfig,
  state: GatewayState,
  ctx: RequestContext,
  maxOutputTokens: number,
  requiredPaymentAmount: bigint,
): Promise<Caller | Response> {
  const identified = { 'X-Request-Id': ctx.requestId }
  const reject = async (
    method: AuthorizedRequest['paymentMethod'],
    httpStatus: 401 | 402 | 403,
    code: string,
    error: Parameters<typeof refuse>[2],
    headers: Record<string, string> = {},
  ): Promise<Response> => {
    await state.obs?.onAuthFailure?.(ctx, { method, code, httpStatus })
    return refuse(c, httpStatus, error, { ...headers, ...identified })
  }
  const unauthenticated = (message: string, code?: string) =>
    ({ message, type: 'authentication_error', ...(code ? { code } : {}) })

  const x402Enabled = isX402AuthEnabled(config)
  const mppEnabled = isMppAuthEnabled(config)
  const keysEnabled = isApiKeyAuthEnabled(config)
  const spendAuthHeader = c.req.header('X-Payment-Signature')
  const authHeader = c.req.header('Authorization') ?? ''

  if (spendAuthHeader) {
    if (!x402Enabled) return refuse(c, 401, unauthenticated('x402 authentication is not configured'), identified)
    const signer = await verifyX402(
      spendAuthHeader,
      config.x402,
      state.nonceStore,
      requiredPaymentAmount,
      false,
    )
    if (!signer) {
      return reject('x402', 402, 'invalid_spend_auth', {
        ...unauthenticated('Invalid X-Payment-Signature', 'invalid_spend_auth'),
        required_amount: requiredPaymentAmount.toString(),
        currency_decimals: config.x402.currencyDecimals ?? 6,
      }, { 'X-Payment-Required': 'spendauth' })
    }
    const paymentPayload = JSON.parse(spendAuthHeader) as Record<string, unknown>
    return {
      consumerId: signer,
      paymentMethod: 'x402',
      keyInfo: null,
      paymentPayload,
      paymentNonceKey: `${String(paymentPayload.commitment).toLowerCase()}:${BigInt(String(paymentPayload.nonce)).toString()}`,
    }
  }

  if (mppEnabled && authHeader.toLowerCase().startsWith('payment ')) {
    const authenticated = await verifyMppCredential(
      authHeader,
      config.mpp!,
      config.x402,
      state.nonceStore,
      requiredPaymentAmount,
      false,
    )
    const decoded = decodeMppCredential(authHeader)
    if (!authenticated || !decoded) {
      return reject(
        'mpp',
        401,
        'invalid_mpp_credential',
        unauthenticated('Invalid Payment credential', 'invalid_mpp_credential'),
        mppChallenge(config),
      )
    }
    return {
      consumerId: authenticated.consumerId,
      paymentMethod: 'mpp',
      keyInfo: null,
      paymentPayload: decoded.payload,
      paymentNonceKey: authenticated.replayKey,
      mppMethod: decoded.method,
      mppCredential: decoded.credential,
      mppPaymentIdentity: authenticated.paymentIdentity,
    }
  }

  if (authHeader.startsWith('Bearer ')) {
    const verify = config.verifyApiKey ?? (config.x402.demoMode ? defaultVerifyApiKey : null)
    if (!verify || !keysEnabled) {
      return reject('apikey', 401, 'api_keys_not_configured', unauthenticated('API key authentication is not configured'))
    }
    const keyInfo = await verify(authHeader)
    if (!keyInfo) return reject('apikey', 401, 'invalid_api_key', unauthenticated('Invalid API key'))
    if (keyInfo.scopes && keyInfo.scopes.length > 0 && !keyInfo.scopes.includes(state.requiredScope)) {
      return reject('apikey', 403, 'insufficient_scope', {
        message: `API key missing required scope: ${state.requiredScope}`,
        type: 'forbidden',
        code: 'insufficient_scope',
      })
    }
    return { consumerId: keyInfo.consumerId, paymentMethod: 'apikey', keyInfo, paymentPayload: null }
  }

  const methods = [x402Enabled && 'x402', mppEnabled && 'mpp', keysEnabled && 'api_key'].filter(Boolean)
  return reject('none', 402, 'payment_required', {
    message: 'Payment required',
    type: 'payment_required',
    payment_methods: methods,
    ...(x402Enabled
      ? {
          x402: {
            operator: config.x402.operatorAddress,
            chain_id: config.x402.chainId,
            credits_address: config.x402.creditsAddress,
            required_amount: requiredPaymentAmount.toString(),
            currency_decimals: config.x402.currencyDecimals ?? 6,
            max_output_tokens: maxOutputTokens,
          },
        }
      : {}),
    ...(mppEnabled ? { mpp: { realm: config.mpp!.realm, method: mppMethod(config) } } : {}),
    ...(keysEnabled ? { api_key: { purchase_url: apiKeyPurchaseUrl(config, slug) } } : {}),
  }, { 'X-Payment-Required': methods.join(', '), ...(mppEnabled ? mppChallenge(config) : {}) })
}
