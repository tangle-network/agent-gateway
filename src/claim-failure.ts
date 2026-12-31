import type { Context } from 'hono'

import { ApiKeyRequestClaimUnavailableError, ApiKeyRequestLimitExceededError } from './api-keys'
import { type AuthorizedRequest, releasePayment } from './dispatch'
import type { GatewayObserver } from './observer'
import { PaymentRecoveryReplayError } from './payment-recovery'
import type { GatewayConfig } from './types'

/** The answer to a request whose limit or payment could not be claimed. Nothing has run yet. */
export async function claimFailure(
  c: Context,
  authz: AuthorizedRequest,
  config: GatewayConfig,
  obs: GatewayObserver | undefined,
  error: unknown,
): Promise<Response> {
  if (error instanceof ApiKeyRequestLimitExceededError) {
    const resetAt = error.claim.reason === 'daily'
      ? error.claim.dailyResetAt
      : error.claim.minuteResetAt
    const retryAfterSeconds = Math.max(1, Math.ceil((resetAt - Date.now()) / 1_000))
    await obs?.onRateLimited?.(
      {
        requestId: authz.requestId,
        agentSlug: authz.agent.slug,
        startMs: authz.startMs,
      },
      { consumerId: authz.consumerId, retryAfterSeconds },
    )
    return c.json(
      {
        error: {
          message: `API key ${error.claim.reason} request limit exceeded`,
          type: 'rate_limit_error',
          code: `api_key_${error.claim.reason}_limit_exceeded`,
          retry_after: retryAfterSeconds,
        },
      },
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
      {
        error: {
          message: 'API key request limits are unavailable',
          type: 'server_error',
          code: error.code,
        },
      },
      { status: 503, headers: { 'X-Request-Id': authz.requestId } },
    )
  }
  const replayedGenericMpp = error instanceof PaymentRecoveryReplayError &&
    authz.paymentMethod === 'mpp' &&
    authz.mppMethod !== 'blueprintevm'
  try {
    await releasePayment(authz, config, 'payment authorization failed')
  } catch (releaseError) {
    console.error(
      `[agent-gateway] payment release failed for ${authz.requestId}:`,
      releaseError instanceof Error ? releaseError.message : String(releaseError),
    )
  }
  await obs?.onAuthFailure?.(
    {
      requestId: authz.requestId,
      agentSlug: authz.agent.slug,
      startMs: authz.startMs,
    },
    {
      method: authz.paymentMethod,
      code: replayedGenericMpp ? 'invalid_mpp_credential' : 'payment_authorization_failed',
      httpStatus: replayedGenericMpp ? 401 : 402,
    },
  )
  const status = replayedGenericMpp ? 401 : 402
  return c.json(
    {
      error: {
        message: replayedGenericMpp ? 'Invalid Payment credential' : 'Payment authorization failed',
        type: replayedGenericMpp ? 'authentication_error' : 'payment_required',
        code: replayedGenericMpp ? 'invalid_mpp_credential' : 'payment_authorization_failed',
      },
    },
    replayedGenericMpp
      ? {
          status,
          headers: {
            'WWW-Authenticate': `Payment realm="${config.mpp!.realm}", method="${config.mpp!.method ?? 'blueprintevm'}"`,
            'X-Request-Id': authz.requestId,
          },
        }
      : { status, headers: { 'X-Payment-Required': 'spendauth', 'X-Request-Id': authz.requestId } },
  )
}
