import { settleAndRecord } from './dispatch-settlement'
import { apiKeyReservationQuote, assertApiKeyRequestClaim } from './api-key-budget'
import {
  assertMppChargeOperation,
  mppPaymentOperationId,
} from './mpp-payment'
import {
  ApiKeyRequestClaimUnavailableError,
  ApiKeyRequestLimitExceededError,
} from './api-keys'
import { errorText } from './error-text'
import { claimStoredNonce, nonceTtlSeconds } from './nonce-store'
import {
  paymentNonceKey,
  type PaymentOperation,
  type PaymentOperationRecoveryResult,
} from './payment-operations'
import { recoveryTiming, updateOwnedPaymentRecovery } from './payment-recovery'
import { logReleaseFailure, requestContext } from './request-log'
import type {
  AuthorizedRequest,
  GatewayState,
  PaymentClaimHooks,
} from './dispatch-types'
import {
  assertX402V1SettlementSafe,
  markRecoveryClaimed,
  markRecoveryReconciled,
  markRecoveryReleasing,
  paymentAuthorizationContext,
  preparePaymentRecovery,
  recoveryTarget,
  relinquishPaymentRecovery,
  requirePaymentRecoveryFence,
} from './dispatch-payment-recovery'
import type { GatewayConfig, SandboxUsageReceipt } from './types'

/** Claim payment ownership after every request guard has accepted the call. */
export async function claimPayment(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  state: GatewayState,
  hooks: PaymentClaimHooks = {},
): Promise<void> {
  assertX402V1SettlementSafe(authz, config)
  if (authz.paymentMethod === 'apikey') {
    if (!authz.keyInfo) {
      throw new ApiKeyRequestClaimUnavailableError('Verified API key identity is unavailable')
    }
    const claimRequest = config.claimApiKeyRequest
    if (!claimRequest) {
      if (
        authz.keyInfo.rateLimitPerMinute !== undefined ||
        authz.keyInfo.dailyLimit !== undefined ||
        (authz.keyInfo.spendingLimitCents !== undefined && authz.keyInfo.spendingLimitCents !== null)
      ) {
        throw new ApiKeyRequestClaimUnavailableError(
          'API key request limits are not configured',
        )
      }
    } else {
      const reservationCents = apiKeyReservationQuote(authz, config)
      let claim
      try {
        claim = await claimRequest({
          keyInfo: authz.keyInfo,
          requestId: authz.requestId,
          requestedAt: new Date(authz.startMs),
          ...(reservationCents !== undefined ? { reservationCents } : {}),
        })
      } catch (error) {
        if (
          error instanceof ApiKeyRequestClaimUnavailableError ||
          error instanceof ApiKeyRequestLimitExceededError
        ) throw error
        throw new ApiKeyRequestClaimUnavailableError(
          'API key request limits could not be checked',
          { cause: error },
        )
      }
      assertApiKeyRequestClaim(claim)
      if (!claim.allowed) throw new ApiKeyRequestLimitExceededError(claim)
      if (reservationCents !== undefined) {
        if (claim.reservedCents !== reservationCents) throw new ApiKeyRequestClaimUnavailableError('API key spending reservation is invalid')
        authz.apiKeyReservedCents = reservationCents
      }
      authz.rateLimitRemaining = Math.min(
        authz.rateLimitRemaining ?? claim.minuteRemaining,
        claim.minuteRemaining,
      )
    }
  } else if (authz.paymentMethod === 'x402' && authz.paymentPayload) {
    await claimX402Payment(authz, authz.paymentPayload, config, state, hooks)
  } else if (authz.paymentMethod === 'mpp') {
    await claimMppPayment(authz, config, state, hooks)
  }

  try {
    await state.obs?.onPaymentVerified?.(
      requestContext(authz),
      {
        method: authz.paymentMethod,
        consumerId: authz.consumerId,
        keyId: authz.keyInfo?.keyId,
      },
    )
  } catch (error) {
    // Observability must not turn a durable claim into a stranded payment.
    console.error(
      '[agent-gateway] payment observer failed for ' + authz.requestId + ':',
      errorText(error),
    )
  }
}

async function claimX402Payment(
  authz: AuthorizedRequest,
  payload: Record<string, unknown>,
  config: GatewayConfig,
  state: GatewayState,
  hooks: PaymentClaimHooks,
): Promise<void> {
  const { demoMode, paymentOperations } = config.x402
  const durable = config.x402.paymentProtocolVersion === 2
  if (durable) {
    await preparePaymentRecovery(authz, config, {
      kind: 'x402',
      operationId: `x402:${paymentNonceKey(payload)}`,
    }, hooks)
  }
  const context = paymentAuthorizationContext(authz)
  if (config.x402.authorizePayment) {
    if (!durable && !demoMode) {
      throw new Error(
        'production x402 version 1 cannot use authorizePayment; ' +
          'use paymentProtocolVersion: 2 with paymentOperations',
      )
    }
    // Version 1 has no durable operation to release if another request wins
    // the shared nonce while this callback is still running. This callback
    // remains only for explicit demo-mode compatibility; production callers
    // must use the durable version 2 operation lifecycle.
    if (!durable && authz.paymentNonceKey) await claimPaymentNonce(state, authz.paymentNonceKey, payload)
    const result = await config.x402.authorizePayment(payload, context)
    if (!result) throw new Error('payment authorization was rejected')
    if (typeof result !== 'boolean') {
      await ownPaymentOperation(authz, payload, result, config, state)
    } else if (durable) {
      throw new Error('version 2 payment authorization did not return an operation')
    }
  } else if (paymentOperations) {
    await ownPaymentOperation(authz, payload, await paymentOperations.claimPayment(payload, context), config, state)
  } else if (authz.paymentNonceKey) {
    await claimPaymentNonce(state, authz.paymentNonceKey, payload)
  }
}

async function claimMppPayment(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  state: GatewayState,
  hooks: PaymentClaimHooks,
): Promise<void> {
  if (!authz.paymentNonceKey) {
    throw new Error('MPP payment has no replay identity')
  }
  const method = (authz.mppMethod ?? config.mpp?.method ?? 'blueprintevm').toLowerCase()
  // Only BlueprinTEVM carries x402 authorization fields. Other MPP methods
  // use the isolated immediate-charge lifecycle below.
  if (method === 'blueprintevm') {
    const payload = durableMppPaymentPayload(authz.paymentPayload)
    if (!payload || !config.x402.paymentOperations) {
      await claimPaymentNonce(state, authz.paymentNonceKey, authz.paymentPayload ?? {})
      return
    }
    await preparePaymentRecovery(authz, config, {
      kind: 'x402',
      operationId: `x402:${paymentNonceKey(payload)}`,
    }, hooks)
    const operation = await config.x402.paymentOperations.claimPayment(payload, paymentAuthorizationContext(authz))
    authz.paymentPayload = payload
    await ownPaymentOperation(authz, payload, operation, config, state)
    return
  }

  const lifecycle = config.mpp?.charge
  if (!lifecycle || lifecycle.protocolVersion !== 1) {
    throw new Error('MPP charge lifecycle is not configured')
  }
  if (!authz.mppCredential) throw new Error('MPP payment credential is unavailable')
  if (!authz.mppPaymentIdentity) throw new Error('MPP payment identity is unavailable')
  const operationId = await mppPaymentOperationId(method, authz.mppPaymentIdentity)
  await preparePaymentRecovery(authz, config, { kind: 'mpp-charge', method, operationId }, hooks)
  await claimPaymentNonce(
    state,
    authz.paymentNonceKey,
    authz.paymentPayload ?? {},
    `${operationId}:${authz.requestId}`,
    () => markRecoveryReconciled(authz, config),
  )
  const operation = await lifecycle.confirmPayment({
    operationId,
    requestId: authz.requestId,
    agentId: authz.agent.id,
    consumerId: authz.consumerId,
    method,
    credential: authz.mppCredential,
    amount: authz.requiredPaymentAmount,
    currencyDecimals: config.x402.currencyDecimals ?? 6,
  })
  const expected = { operationId, requestId: authz.requestId, method }
  assertMppChargeOperation(operation, expected, ['confirmed'], false)
  authz.mppChargeOperation = operation
  await markRecoveryClaimed(authz, config)
  assertMppChargeOperation(operation, expected, ['confirmed'])
}

/** Take a claimed operation for this request, then its shared nonce. */
async function ownPaymentOperation(
  authz: AuthorizedRequest,
  payload: Record<string, unknown>,
  operation: PaymentOperation,
  config: GatewayConfig,
  state: GatewayState,
): Promise<void> {
  if (operation.protocolVersion !== 2) {
    throw new Error('payment operation protocol version mismatch')
  }
  // A recovery record exists only where the protocol demands one.
  if (authz.paymentRecoveryId && operation.operationId !== authz.paymentRecoveryId) {
    throw new Error('x402 payment operation identity mismatch')
  }
  if (!config.x402.paymentOperations) {
    throw new Error('durable payment operations are required to settle a claimed operation')
  }
  authz.paymentOperationAcquired = operation.acquiredByRequestId === authz.requestId
  if (!authz.paymentOperationAcquired) {
    throw new Error('payment operation was already claimed')
  }
  // Attach owned state before the shared nonce claim. If that claim fails,
  // the caller can persist release recovery after an ambiguous refund.
  authz.paymentOperation = operation
  await markRecoveryClaimed(authz, config)
  if (!authz.paymentNonceKey) return
  await claimPaymentNonce(
    state,
    authz.paymentNonceKey,
    payload,
    `${operation.operationId}:${authz.requestId}`,
    () => logReleaseFailure(authz, releasePayment(authz, config, 'shared payment nonce was already owned')),
  )
}

/** Claim the nonce that every worker and both payment protocols share, or undo and refuse. */
async function claimPaymentNonce(
  state: GatewayState,
  nonceKey: string,
  payload: Record<string, unknown>,
  ownerId?: string,
  undo?: () => Promise<void>,
): Promise<void> {
  const expiry = payload.expiry === undefined
    ? BigInt(Math.floor(Date.now() / 1000) + 3600)
    : BigInt(String(payload.expiry))
  const ttl = nonceTtlSeconds(expiry)
  if (ttl !== undefined && await claimStoredNonce(state.nonceStore, nonceKey, ttl, ownerId)) return
  await undo?.()
  throw new Error('payment nonce was already consumed')
}

/** Release an owned operation when execution cannot produce a valid receipt. `unused` says that no work ran for this request. */
export async function releasePayment(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  reason: string,
  unused = false,
): Promise<void> {
  if (authz.apiKeyReservedCents !== undefined && authz.keyInfo) {
    await config.apiKeyReservationLifecycle!.release(authz.keyInfo.keyId, authz.requestId, unused)
  }
  const ownsX402 = authz.paymentOperation &&
    authz.paymentOperationAcquired === true &&
    config.x402.paymentOperations
  const ownsMpp = authz.mppChargeOperation && config.mpp?.charge
  if (!ownsX402 && !ownsMpp) {
    await relinquishPaymentRecovery(authz, config, Date.now())
    return
  }
  let reconciled = false
  try {
    await markRecoveryReleasing(authz, config, reason)
    if (ownsX402) {
      authz.paymentOperation = await config.x402.paymentOperations!.releasePayment(
        authz.paymentOperation!,
        reason,
      )
    } else {
      const operation = await config.mpp!.charge!.releasePayment(authz.mppChargeOperation!, reason)
      assertMppChargeOperation(
        operation,
        {
          operationId: authz.mppChargeOperation!.operationId,
          requestId: authz.requestId,
          method: authz.mppChargeOperation!.method,
        },
        ['released'],
        false,
      )
      authz.mppChargeOperation = operation
    }
    await markRecoveryReconciled(authz, config)
    reconciled = true
  } finally {
    if (!reconciled) {
      try {
        await relinquishPaymentRecovery(authz, config, Date.now())
      } catch {
        // Preserve the original provider or metadata error. A later worker
        // retry still has the durable row when cleanup itself is unavailable.
      }
    }
  }
}

/** Mark a durable reservation active immediately before sandbox execution. */
export async function beginPaymentExecution(
  authz: AuthorizedRequest,
  config: GatewayConfig,
): Promise<void> {
  if (authz.paymentOperation && authz.paymentOperationAcquired === true && config.x402.paymentOperations) {
    authz.paymentOperation = await config.x402.paymentOperations.beginPaymentExecution(authz.paymentOperation)
  }
}

/** Persist the sandbox handoff immediately before the adapter call. */
export async function markPaymentExecutionStarted(
  authz: AuthorizedRequest,
  config: GatewayConfig,
): Promise<void> {
  if (authz.apiKeyReservedCents !== undefined && authz.keyInfo) {
    await config.apiKeyReservationLifecycle!.begin(authz.keyInfo.keyId, authz.requestId)
  }
  await updateExecutionLease(authz, config, true)
}

/** Renew the live execution lease while a provider stream is still open. */
export async function renewPaymentExecution(
  authz: AuthorizedRequest,
  config: GatewayConfig,
): Promise<void> {
  await updateExecutionLease(authz, config, false)
}

async function updateExecutionLease(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  markStarted: boolean,
): Promise<void> {
  if (!authz.paymentRecoveryId) return
  const recovery = config.paymentRecovery
  if (!recovery) throw new Error('durable payment recovery is not configured')
  const fenceId = requirePaymentRecoveryFence(authz)
  const now = Date.now()
  const fallbackAt = now + recoveryTiming(recovery).receiptTimeoutMs
  await updateOwnedPaymentRecovery(recovery.store, authz.paymentRecoveryId, fenceId, (record) => ({
    ...record,
    state: 'executing',
    ...(markStarted
      ? { payment: recoveryTarget(authz, record.payment), workStarted: true }
      : {}),
    fallbackAt,
    lease: { id: fenceId, expiresAt: fallbackAt },
    nextAttemptAt: fallbackAt,
  }), now)
}

/**
 * Settle enforced failed-run usage; release only before sandbox work.
 * Retain unresolved ownership and measured receipts for background recovery.
 */
export async function releasePaymentAfterFailure(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  reason: string,
  workObserved: boolean,
  usage?: SandboxUsageReceipt,
): Promise<void> {
  if (usage?.budgetEnforced === true) {
    try {
      await settleAndRecord(authz, usage, config, config.observer)
      return
    } catch (error) {
      // Settlement owns durable receipt capture before external effects. Keep
      // its measured recovery record if acknowledgement or attribution failed.
      console.error(`[agent-gateway] failed-run receipt settlement pending for ${authz.requestId}:`,
        errorText(error))
    }
  }
  if (workObserved) {
    const recovery = config.paymentRecovery
    if (recovery && authz.paymentRecoveryId) {
      const fenceId = requirePaymentRecoveryFence(authz)
      await updateOwnedPaymentRecovery(recovery.store, authz.paymentRecoveryId, fenceId, (record) => {
        if (record.state === 'settling' && record.usage) {
          return { ...record, lease: undefined, nextAttemptAt: Date.now() }
        }
        const fallbackAt = record.fallbackAt ??
          Date.now() + recoveryTiming(recovery).receiptTimeoutMs
        return {
          ...record,
          state: 'retained',
          payment: recoveryTarget(authz, record.payment),
          workStarted: true,
          fallbackAt,
          reason,
          lease: undefined,
          nextAttemptAt: fallbackAt,
        }
      })
    }
    if (authz.paymentOperation && authz.paymentOperationAcquired === true && config.x402.paymentOperations) {
      authz.paymentOperation = await config.x402.paymentOperations.retainPayment(authz.paymentOperation, reason)
    }
    console.error(
      `[agent-gateway] retaining payment ownership after sandbox work for ${authz.requestId}: ${reason}`,
    )
    return
  }
  await releasePayment(authz, config, reason)
}

export async function reclaimPayment(
  operationId: string,
  config: GatewayConfig,
): Promise<PaymentOperationRecoveryResult> {
  if (!config.x402.paymentOperations) throw new Error('durable payment operations are not configured')
  return config.x402.paymentOperations.reclaimPayment(operationId)
}

function durableMppPaymentPayload(
  payload: Record<string, unknown> | null,
): Record<string, unknown> | undefined {
  if (!payload) return undefined
  const commitment = payload.commitment ?? payload.from
  const amount = payload.amount ?? payload.value
  const nonce = payload.nonce
  if (typeof commitment !== 'string' || commitment.length === 0) return undefined
  if (amount === undefined || nonce === undefined) return undefined
  const amountText = String(amount)
  const nonceText = String(nonce)
  if (!/^\d+$/.test(amountText) || !/^\d+$/.test(nonceText)) return undefined
  const expiryText = payload.expiry === undefined
    ? String(Math.floor(Date.now() / 1000) + 3600)
    : String(payload.expiry)
  if (!/^\d+$/.test(expiryText)) return undefined
  return {
    ...payload,
    commitment,
    amount: amountText,
    nonce: nonceText,
    expiry: expiryText,
  }
}
