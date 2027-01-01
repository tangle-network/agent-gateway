import {
  type AuthorizedRequest,
  releasePayment,
  settleAndRecord,
} from './dispatch'
import { errorText } from './error-text'
import { assertMppChargeOperation } from './mpp-payment'
import {
  deserializePaymentOperation,
  PaymentRecoveryFenceError,
  reconciledRecovery,
  recoveryTiming,
  sameRecoveryUsage,
  updateOwnedPaymentRecovery,
  type PaymentRecoveryRecord,
} from './payment-recovery'
import type { AgentMeta, GatewayConfig, SandboxUsageReceipt } from './types'

interface RecoveryWorkerOptions {
  now?: number
  /** Fresh wall-clock source for each row's lease and retry timestamps. */
  clock?: () => number
  workerId?: string
}

export interface RecoverPaymentOptions extends RecoveryWorkerOptions {
  /** Process one requested row even when its normal retry time is later. */
  force?: boolean
  /** Exact receipt recovered from a durable protocol record, such as an A2A task. */
  usage?: SandboxUsageReceipt
}

/** Batch recovery never accepts receipt data because each receipt belongs to one row. */
export interface RecoverPaymentsOptions extends RecoveryWorkerOptions {
  limit?: number
}

export interface PaymentRecoveryRun {
  scanned: number
  reconciled: number
  deferred: number
  failed: number
}

/** Scan and reconcile due payment rows. Safe to run concurrently on many workers. */
export async function recoverPayments(
  config: GatewayConfig,
  options: RecoverPaymentsOptions = {},
): Promise<PaymentRecoveryRun> {
  const recovery = config.paymentRecovery
  if (!recovery) throw new Error('durable payment recovery is not configured')
  const scanNow = options.now ?? recoveryNow(options)
  const limit = options.limit ?? 100
  if (!Number.isSafeInteger(limit) || limit <= 0) {
    throw new Error('payment recovery limit must be a positive safe integer')
  }
  const due = await recovery.store.listDue(scanNow, limit)
  const run: PaymentRecoveryRun = { scanned: due.length, reconciled: 0, deferred: 0, failed: 0 }
  for (const candidate of due) {
    try {
      const result = await recoverPayment(candidate.id, config, {
        force: false,
        ...(options.clock ? { clock: options.clock } : {}),
        ...(options.workerId ? { workerId: options.workerId } : {}),
      })
      if (result?.state === 'reconciled') run.reconciled += 1
      else run.deferred += 1
    } catch {
      run.failed += 1
    }
  }
  return run
}

/** Reconcile one payment identity. Hosts can expose this through a private worker API. */
export async function recoverPayment(
  recoveryId: string,
  config: GatewayConfig,
  options: RecoverPaymentOptions = {},
): Promise<PaymentRecoveryRecord | undefined> {
  const recovery = config.paymentRecovery
  if (!recovery) throw new Error('durable payment recovery is not configured')
  const scanNow = options.now ?? recoveryNow(options)
  const current = await recovery.store.get(recoveryId)
  if (!current || current.state === 'reconciled') return current
  if (!options.force && current.nextAttemptAt > scanNow) return current
  const now = options.now ?? recoveryNow(options)

  const leaseId = globalThis.crypto.randomUUID()
  const leased = await acquireLease(
    current.id,
    config,
    options.workerId ? `${options.workerId}:${leaseId}` : leaseId,
    now,
  )
  if (!leased) return recovery.store.get(recoveryId)
  const fenceId = requireFence(leased)

  try {
    const ready = options.usage
      ? await persistRecoveredUsage(leased, options.usage, config, now)
      : leased
    await reconcileLeased(ready, config, now)
  } catch (error) {
    const message = errorText(error)
    const failedAt = options.now ?? recoveryNow(options)
    try {
      await updateOwnedPaymentRecovery(recovery.store, recoveryId, fenceId, (record) => ({
        ...record,
        attempts: record.attempts + 1,
        lastError: message,
        lease: undefined,
        nextAttemptAt: failedAt + recoveryTiming(recovery).retryDelayMs,
      }), failedAt)
    } catch (updateError) {
      if (!(updateError instanceof PaymentRecoveryFenceError)) throw updateError
    }
    throw error
  }
  return recovery.store.get(recoveryId)
}

function recoveryNow(options: RecoveryWorkerOptions): number {
  return options.clock?.() ?? Date.now()
}

async function reconcileLeased(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
  now: number,
): Promise<void> {
  if (record.payment.kind === 'mpp-charge' && !record.payment.operation) {
    record = await recoverUnknownMppCharge(record, config, now)
  }
  if (record.state === 'reconciled') return

  if (record.state === 'claiming') {
    if (record.payment.kind !== 'x402') throw new Error('MPP charge confirmation remains unresolved')
    await reclaimUnknownOperation(record, config, now)
    return
  }

  if (record.state === 'claimed' && !record.workStarted) {
    await releaseRecoveredPayment(record, config, 'request ended before sandbox execution', now)
    return
  }

  if (record.state === 'releasing') {
    await releaseRecoveredPayment(record, config, record.reason ?? 'payment recovery release', now)
    return
  }

  if (
    record.state === 'executing' ||
    record.state === 'retained' ||
    record.state === 'settling' ||
    (record.state === 'claimed' && record.workStarted)
  ) {
    if (!record.usage && record.fallbackAt !== undefined && record.fallbackAt > now) {
      await updateLeased(record, config, (current) => ({
        ...current,
        lease: undefined,
        nextAttemptAt: record.fallbackAt!,
      }), now)
      return
    }
    await settleRecoveredPayment(record, config)
    return
  }

  throw new Error(`payment recovery cannot reconcile state ${record.state}`)
}

async function recoverUnknownMppCharge(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
  now: number,
): Promise<PaymentRecoveryRecord> {
  if (record.payment.kind !== 'mpp-charge') return record
  const method = record.payment.method
  const operationId = record.payment.operationId
  const lifecycle = config.mpp?.charge
  if (!lifecycle || lifecycle.protocolVersion !== 1) {
    throw new Error('MPP charge recovery is not configured')
  }
  const result = await lifecycle.recoverPayment(operationId)
  if (!('protocolVersion' in result)) {
    if (result.operationId !== operationId) {
      throw new Error('MPP recovery operation id mismatch')
    }
    if (result.state === 'not-found') {
      return updateLeased(record, config, (current) => reconciledRecovery(current, now), now)
    }
    throw new Error('MPP charge confirmation is still pending')
  }
  assertMppChargeOperation(
    result,
    {
      operationId,
      requestId: record.attribution.requestId,
      method,
    },
    ['confirmed', 'releasing', 'released'],
    false,
  )
  return updateLeased(record, config, (current) => {
    const next: PaymentRecoveryRecord = {
      ...current,
      payment: { kind: 'mpp-charge', method, operationId, operation: result },
    }
    if (result.state === 'released') return reconciledRecovery(next, now)
    if (result.state === 'releasing') return { ...next, state: 'releasing' }
    return { ...next, state: current.workStarted ? 'executing' : 'claimed' }
  }, now)
}

async function releaseRecoveredPayment(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
  reason: string,
  now: number,
): Promise<void> {
  if (record.payment.kind === 'x402' && !record.payment.operation) {
    await reclaimUnknownOperation(record, config, now)
    return
  }
  await releasePayment(ownedRequest(record), config, reason)
}

/** Close a row whose claim or release lost its acknowledgement, once the provider says the funds are free. */
async function reclaimUnknownOperation(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
  now: number,
): Promise<void> {
  if (!config.x402.paymentOperations) throw new Error('x402 payment recovery is not configured')
  const recovered = await config.x402.paymentOperations.reclaimPayment(record.payment.operationId)
  if (recovered.state === 'not-found') {
    if (recovered.operationId !== record.payment.operationId) {
      throw new Error('x402 recovery operation id mismatch')
    }
  } else if (recovered.state !== 'released' && recovered.state !== 'reclaimed') {
    throw new Error(`x402 payment recovered in state ${recovered.state}`)
  }
  await updateLeased(record, config, (current) => reconciledRecovery(current, now), now)
}

/** The request a row stands for, with the payment operation it owns. */
function ownedRequest(record: PaymentRecoveryRecord): AuthorizedRequest {
  const authz = authorizedRequest(record)
  if (!record.payment.operation) throw new Error(`${record.payment.kind} payment operation is missing`)
  return record.payment.kind === 'x402'
    ? {
        ...authz,
        paymentOperation: deserializePaymentOperation(record.payment.operation),
        paymentOperationAcquired: true,
      }
    : { ...authz, mppChargeOperation: record.payment.operation }
}

async function settleRecoveredPayment(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
): Promise<void> {
  const fallback = record.settlementBasis === 'quoted-ceiling' || !record.usage
  const usage = record.usage ?? quotedCeilingUsage(record)
  const settlementBasis = fallback
    ? 'quoted-ceiling'
    : record.settlementBasis ?? 'usage-receipt'
  await settleAndRecord(
    ownedRequest(record),
    usage,
    config,
    config.observer,
    {
      usageAlreadyRecorded: record.usageRecorded,
      settlementBasis,
      ...(settlementBasis === 'quoted-ceiling' && record.payment.kind === 'x402'
        ? { paymentAmount: BigInt(record.attribution.requiredAmount) }
        : {}),
    },
  )
}

function quotedCeilingUsage(record: PaymentRecoveryRecord): SandboxUsageReceipt {
  const amount = BigInt(record.attribution.requiredAmount)
  const providerCostUsd = baseUnitsToNumber(amount, record.attribution.currencyDecimals)
  if (!Number.isFinite(providerCostUsd) || providerCostUsd < 0) {
    throw new Error('quoted payment ceiling cannot be represented as USD')
  }
  return {
    inputTokens: 0,
    outputTokens: 0,
    reasoningTokens: 0,
    toolTokens: 0,
    toolCallCount: 0,
    providerCostUsd,
    budgetEnforced: true,
  }
}

function baseUnitsToNumber(amount: bigint, decimals: number): number {
  const digits = amount.toString().padStart(decimals + 1, '0')
  if (decimals === 0) return Number(digits)
  const split = digits.length - decimals
  return Number(`${digits.slice(0, split)}.${digits.slice(split)}`)
}

function authorizedRequest(record: PaymentRecoveryRecord): AuthorizedRequest {
  const attribution = record.attribution
  if (attribution.tokenAccounting !== undefined && attribution.tokenAccounting !== 'inclusive') {
    throw new Error('unsupported payment token accounting basis')
  }
  return {
    tokenAccounting: attribution.tokenAccounting ?? 'additive',
    agent: recoveryAgent(record),
    consumerId: attribution.consumerId,
    paymentMethod: attribution.paymentMethod,
    keyInfo: null,
    userMessage: '[payment recovery]',
    rateLimitRemaining: undefined,
    requestId: attribution.requestId,
    startMs: attribution.startMs,
    maxOutputTokens: attribution.maxOutputTokens,
    executionBudget: attribution.executionBudget,
    requiredPaymentAmount: BigInt(attribution.requiredAmount),
    paymentPayload: null,
    paymentRecoveryId: record.id,
    paymentRecoveryFence: requireFence(record),
  }
}

function recoveryAgent(record: PaymentRecoveryRecord): AgentMeta {
  const attribution = record.attribution
  return {
    id: attribution.agentId,
    ownerId: '[payment recovery]',
    slug: attribution.agentSlug,
    pricePerTokenUsd: attribution.pricePerTokenUsd,
    platformFeePercent: attribution.platformFeePercent,
    sandboxEndpoint: null,
    remoteSandboxId: null,
    remoteBearerToken: null,
    enabled: true,
  }
}

async function acquireLease(
  id: string,
  config: GatewayConfig,
  workerId: string,
  now: number,
): Promise<PaymentRecoveryRecord | undefined> {
  const recovery = config.paymentRecovery!
  for (let attempt = 0; attempt < 16; attempt += 1) {
    const current = await recovery.store.get(id)
    if (!current || current.state === 'reconciled') return current
    if (current.lease && current.lease.expiresAt > now) return undefined
    const next: PaymentRecoveryRecord = {
      ...current,
      revision: current.revision + 1,
      lease: { id: workerId, expiresAt: now + recoveryTiming(recovery).leaseMs },
      updatedAt: now,
    }
    if (await recovery.store.compareAndSet(current, next)) return next
  }
  throw new Error(`payment recovery record ${id} changed too many times`)
}

/** Write a row that this worker still holds the lease of. */
function updateLeased(
  record: PaymentRecoveryRecord,
  config: GatewayConfig,
  update: (current: PaymentRecoveryRecord) => PaymentRecoveryRecord,
  now: number,
): Promise<PaymentRecoveryRecord> {
  return updateOwnedPaymentRecovery(config.paymentRecovery!.store, record.id, requireFence(record), update, now)
}

function requireFence(record: PaymentRecoveryRecord): string {
  if (!record.lease?.id) throw new Error(`payment recovery record ${record.id} has no owner fence`)
  return record.lease.id
}

async function persistRecoveredUsage(
  record: PaymentRecoveryRecord,
  usage: SandboxUsageReceipt,
  config: GatewayConfig,
  now: number,
): Promise<PaymentRecoveryRecord> {
  assertRecoveryUsage(usage, record.attribution.tokenAccounting ?? 'additive')
  return updateLeased(record, config, (current) => {
    if (current.usage && !sameRecoveryUsage(current.usage, usage)) {
      throw new Error('payment recovery receipt does not match persisted usage')
    }
    return {
      ...current,
      state: 'settling',
      workStarted: true,
      usage,
      settlementBasis: 'usage-receipt',
      nextAttemptAt: now,
    }
  }, now)
}

function assertRecoveryUsage(usage: SandboxUsageReceipt, tokenAccounting: 'inclusive' | 'additive'): void {
  for (const [name, value] of [
    ['inputTokens', usage.inputTokens],
    ['outputTokens', usage.outputTokens],
    ['reasoningTokens', usage.reasoningTokens],
    ['toolTokens', usage.toolTokens],
    ['toolCallCount', usage.toolCallCount],
  ] as const) {
    if (value === undefined && tokenAccounting === 'inclusive' && (name === 'reasoningTokens' || name === 'toolTokens')) continue
    if (value === undefined || !Number.isSafeInteger(value) || value < 0) {
      throw new Error(`payment recovery ${name} must be a non-negative safe integer`)
    }
  }
  if (!Number.isFinite(usage.providerCostUsd) || usage.providerCostUsd < 0) {
    throw new Error('payment recovery providerCostUsd must be finite and non-negative')
  }
  if (usage.budgetEnforced !== true) {
    throw new Error('payment recovery receipt must confirm budget enforcement')
  }
}
