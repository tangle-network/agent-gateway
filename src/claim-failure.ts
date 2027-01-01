import type { Context } from 'hono'

import { ApiKeyRequestClaimUnavailableError, ApiKeyRequestLimitExceededError } from './api-keys'
import { mppChallenge, refuse } from './chat-refusal'
import { type AuthorizedRequest, releasePayment } from './dispatch'
import type { GatewayObserver } from './observer'
import { PaymentRecoveryReplayError } from './payment-recovery'
import { logReleaseFailure, requestContext } from './request-log'
import type { GatewayConfig } from './types'

/** Why an API key may not start a request now, for every protocol to word. Nothing for any other error. */
export function apiKeyClaimRefusal(authz: AuthorizedRequest, error: unknown): {
  status: 429 | 503
  message: string
  code: string
  retryAfterSeconds?: number
  headers: Record<string, string>
} | undefined {
  const headers = { 'X-Request-Id': authz.requestId }
  if (error instanceof ApiKeyRequestClaimUnavailableError) {
    return { status: 503, message: 'API key request limits are unavailable', code: error.code, headers }
  }
  if (!(error instanceof ApiKeyRequestLimitExceededError)) return undefined
  const { reason, dailyResetAt, minuteResetAt, minuteRemaining, dailyRemaining } = error.claim
  const resetAt = reason === 'daily' ? dailyResetAt : minuteResetAt
  const retryAfterSeconds = Math.max(1, Math.ceil((resetAt - Date.now()) / 1_000))
  return {
    status: 429,
    message: `API key ${reason} request limit exceeded`,
    code: `api_key_${reason}_limit_exceeded`,
    retryAfterSeconds,
    headers: {
      ...headers,
      'Retry-After': String(retryAfterSeconds),
      'X-RateLimit-Remaining': String(minuteRemaining),
      'X-RateLimit-Daily-Remaining': String(dailyRemaining),
    },
  }
}

/** The answer to a request whose limit or payment could not be claimed. Nothing has run yet. */
export async function claimFailure(
  c: Context,
  authz: AuthorizedRequest,
  config: GatewayConfig,
  obs: GatewayObserver | undefined,
  error: unknown,
): Promise<Response> {
  const keyRefusal = apiKeyClaimRefusal(authz, error)
  if (keyRefusal) {
    const { status, message, code, retryAfterSeconds, headers } = keyRefusal
    if (retryAfterSeconds === undefined) return refuse(c, status, { message, type: 'server_error', code }, headers)
    await obs?.onRateLimited?.(requestContext(authz), { consumerId: authz.consumerId, retryAfterSeconds })
    return refuse(c, status, { message, type: 'rate_limit_error', code, retry_after: retryAfterSeconds }, headers)
  }
  const replayedGenericMpp = error instanceof PaymentRecoveryReplayError &&
    authz.paymentMethod === 'mpp' &&
    authz.mppMethod !== 'blueprintevm'
  await logReleaseFailure(authz, releasePayment(authz, config, 'payment authorization failed'))
  const httpStatus = replayedGenericMpp ? 401 : 402
  const code = replayedGenericMpp ? 'invalid_mpp_credential' : 'payment_authorization_failed'
  await obs?.onAuthFailure?.(requestContext(authz), { method: authz.paymentMethod, code, httpStatus })
  return replayedGenericMpp
    ? refuse(c, httpStatus, { message: 'Invalid Payment credential', type: 'authentication_error', code }, {
        ...mppChallenge(config),
        'X-Request-Id': authz.requestId,
      })
    : refuse(c, httpStatus, { message: 'Payment authorization failed', type: 'payment_required', code }, {
        'X-Payment-Required': 'spendauth',
        'X-Request-Id': authz.requestId,
      })
}
