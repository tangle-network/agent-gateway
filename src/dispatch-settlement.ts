import { errorText } from './error-text'
import type { GatewayObserver } from './observer'
import { requestContext } from './request-log'
import { actualX402Amount, billableTokenCount } from './dispatch-pricing'
import {
  assertX402V1SettlementSafe,
  markRecoveryReconciled,
  markRecoverySettling,
  markRecoveryUsageRecorded,
} from './dispatch-payment-recovery'
import type {
  AuthorizedRequest,
  SettleAndRecordOptions,
} from './dispatch-types'
import type { GatewayConfig, SandboxUsageReceipt } from './types'

/**
 * Record usage, settle payment, and invoke the observer. Both wire formats
 * call this once their stream has drained, so settlement happens exactly once
 * per request regardless of protocol.
 */
export async function settleAndRecord(
  authz: AuthorizedRequest,
  usage: SandboxUsageReceipt,
  config: GatewayConfig,
  obs: GatewayObserver | undefined,
  options: SettleAndRecordOptions = {},
): Promise<void> {
  const { agent } = authz
  assertX402V1SettlementSafe(authz, config)
  const settlementBasis = options.settlementBasis ?? 'usage-receipt'
  await markRecoverySettling(authz, usage, settlementBasis, config)
  if (options.usageAlreadyRecorded) await markRecoveryUsageRecorded(authz, config)
  const tokenCost = billableTokenCount(usage.inputTokens, usage.outputTokens,
    usage.reasoningTokens, usage.toolTokens, authz.tokenAccounting) * agent.pricePerTokenUsd
  const totalCost = Math.max(tokenCost, usage.providerCostUsd)
  const ownerEarned = totalCost * (1 - agent.platformFeePercent)
  const platformFee = totalCost * agent.platformFeePercent
  const usageEvent = {
    requestId: authz.requestId,
    agentId: agent.id,
    agentSlug: agent.slug,
    consumerId: authz.consumerId,
    paymentMethod: authz.paymentMethod,
    inputTokens: usage.inputTokens,
    outputTokens: usage.outputTokens,
    reasoningTokens: usage.reasoningTokens,
    toolTokens: usage.toolTokens,
    toolCallCount: usage.toolCallCount,
    providerCostUsd: usage.providerCostUsd,
    totalCostUsd: totalCost,
    ownerEarnedUsd: ownerEarned,
    platformFeeUsd: platformFee,
    durationMs: Date.now() - authz.startMs,
    settlementBasis,
  }
  const ctx = requestContext(authz)
  const durable = authz.paymentOperation !== undefined && config.x402.paymentOperations !== undefined
  try {
    if (authz.paymentOperation && config.x402.paymentOperations) {
      const amount = options.paymentAmount ?? actualX402Amount(
        agent.pricePerTokenUsd,
        usage.inputTokens,
        usage.outputTokens,
        usage.reasoningTokens,
        usage.toolTokens,
        config.x402.currencyDecimals,
        usage.providerCostUsd,
        authz.tokenAccounting ?? 'inclusive',
      )
      if (options.paymentAlreadySettled) {
        if (
          authz.paymentOperation.state !== 'settled' ||
          authz.paymentOperation.settledAmount !== amount
        ) {
          throw new Error('authoritative payment state does not match finalization')
        }
      } else {
        authz.paymentOperation = await config.x402.paymentOperations.settlePayment(
          authz.paymentOperation,
          { amount, totalCostUsd: totalCost, usage, basis: settlementBasis },
        )
      }
    }
    // A durable settlement happened first: if attribution storage is unavailable,
    // recovery must never refund delivered work. Legacy adapters get attribution before
    // the charge, because their settlement callback may resolve that usage row.
    if (!options.usageAlreadyRecorded) {
      await config.recordUsage(usageEvent)
      await options.onUsageRecorded?.()
      await markRecoveryUsageRecorded(authz, config)
    }
    // Generic MPP charge methods confirm before the response, so nothing is left to charge.
    if (!durable && !authz.mppChargeOperation) {
      await config.settlePayment?.(
        {
          method: authz.paymentMethod,
          consumerId: authz.consumerId,
          requestId: authz.requestId,
        },
        totalCost,
      )
    }
    await markRecoveryReconciled(authz, config)
  } catch (err) {
    const msg = errorText(err)
    console.error(`[agent-gateway] settlement failed for ${authz.consumerId}: ${msg}`)
    await obs?.onSettlementError?.(ctx, {
      consumerId: authz.consumerId,
      method: authz.paymentMethod,
      errorMessage: msg,
    })
    throw err
  }
  try {
    await obs?.onRequestComplete?.(ctx, usageEvent)
  } catch (error) {
    console.error(`[agent-gateway] completion observer failed for ${authz.requestId}:`, errorText(error))
  }
}
