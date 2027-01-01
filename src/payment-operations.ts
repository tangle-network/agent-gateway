import type {
  PaymentSettlementBasis,
  SandboxUsageReceipt,
  SandboxExecutionBudget,
} from './payment-types'

/** Version negotiated by gateways that use durable payment operations. */
export const PAYMENT_PROTOCOL_VERSION = 2 as const

export type PaymentOperationState =
  | 'claiming'
  | 'claimed'
  | 'executing'
  | 'retained'
  | 'settling'
  | 'settled'
  | 'releasing'
  | 'released'
  | 'reclaimable'
  | 'reclaimed'

/** Fenced result for a recovery lookup that found no provider operation. */
export interface PaymentOperationNotFound {
  protocolVersion: typeof PAYMENT_PROTOCOL_VERSION
  operationId: string
  state: 'not-found'
}

export type PaymentOperationRecoveryResult = PaymentOperation | PaymentOperationNotFound

/** Durable ownership of one signed payment authorization. */
export interface PaymentOperation {
  protocolVersion: typeof PAYMENT_PROTOCOL_VERSION
  operationId: string
  /** Request that atomically created this operation. Idempotent reads retain the original value. */
  acquiredByRequestId: string
  executionStartedAt?: number
  retentionReason?: string
  nonceKey: string
  authorizationId: string
  reservedAmount: bigint
  settledAmount: bigint
  refundAmount: bigint
  expiresAt: number
  state: PaymentOperationState
}

export interface PaymentAuthorizationContext {
  requestId: string
  agentId: string
  requiredAmount: bigint
  maxOutputTokens: number
  executionBudget: SandboxExecutionBudget
}

export interface PaymentSettlementInput {
  amount: bigint
  totalCostUsd: number
  usage: SandboxUsageReceipt
  /** Distinguishes a provider receipt from the bounded missing-receipt fallback. */
  basis: PaymentSettlementBasis
}

/**
 * One payment lifecycle shared by every payment-backed gateway surface.
 * Implementations must persist the operation before external side effects.
 */
export interface PaymentOperations {
  readonly protocolVersion: typeof PAYMENT_PROTOCOL_VERSION
  claimPayment(
    payload: Record<string, unknown>,
    context: PaymentAuthorizationContext,
  ): Promise<PaymentOperation>
  /** Prevent expiry reclaim while the sandbox can consume provider resources. */
  beginPaymentExecution(operation: PaymentOperation): Promise<PaymentOperation>
  /** Preserve funds after work when the final usage receipt is still missing. */
  retainPayment(operation: PaymentOperation, reason: string): Promise<PaymentOperation>
  settlePayment(
    operation: PaymentOperation,
    input: PaymentSettlementInput,
  ): Promise<PaymentOperation>
  /**
   * Read the authoritative durable operation without changing its state.
   * Recovery uses this to avoid repeating a provider settlement after the
   * provider committed but the task finalization write lost its acknowledgement.
   */
  getPaymentOperation(operationId: string): Promise<PaymentOperationRecoveryResult>
  /**
   * Release an unused authorization.
   * Repeated calls must recover an ambiguous acknowledgement by operationId.
   */
  releasePayment(operation: PaymentOperation, reason: string): Promise<PaymentOperation>
  reclaimPayment(operationId: string): Promise<PaymentOperationRecoveryResult>
}

export interface MemoryPaymentOperationsOptions {
  now?: () => number
  onClaim?: (operation: PaymentOperation) => Promise<void>
  onSettle?: (operation: PaymentOperation, input: PaymentSettlementInput) => Promise<void>
  onRelease?: (operation: PaymentOperation, reason: string) => Promise<void>
  onReclaim?: (operation: PaymentOperation) => Promise<void>
}

/** Small atomic implementation used by single-process deployments and tests. */
export class MemoryPaymentOperations implements PaymentOperations {
  readonly protocolVersion = PAYMENT_PROTOCOL_VERSION
  private readonly operations = new Map<string, PaymentOperation>()
  /** The settlement, release or recovery that is running for an operation. Later callers wait for it. */
  private readonly flights = new Map<string, Promise<PaymentOperation>>()
  private readonly now: () => number

  constructor(private readonly options: MemoryPaymentOperationsOptions = {}) {
    if ((options.onClaim || options.onSettle || options.onRelease) && !options.onReclaim) {
      throw new Error('onReclaim is required when payment callbacks can lose acknowledgement')
    }
    this.now = options.now ?? (() => Math.floor(Date.now() / 1000))
  }

  async claimPayment(
    payload: Record<string, unknown>,
    context: PaymentAuthorizationContext,
  ): Promise<PaymentOperation> {
    const nonceKey = paymentNonceKey(payload)
    const operationId = `x402:${nonceKey}`
    const existing = this.operations.get(operationId)
    if (existing) {
      if (existing.state === 'claiming') throw new Error('payment operation is being recovered')
      throw new Error('payment operation was already claimed')
    }

    const reservedAmount = unsignedAmount(payload.amount)
    if (reservedAmount < context.requiredAmount) {
      throw new Error('payment authorization is below the request ceiling')
    }
    const expiresAt = unsignedAmount(payload.expiry, 'expiry')
    if (expiresAt > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('payment expiry is too large')
    if (Number(expiresAt) <= this.now()) throw new Error('payment authorization has expired')

    // The map write is synchronous. No second caller can observe a free nonce
    // between the uniqueness check and ownership write.
    const operation = this.store({
      protocolVersion: PAYMENT_PROTOCOL_VERSION,
      operationId,
      acquiredByRequestId: context.requestId,
      nonceKey,
      authorizationId: typeof payload.authHash === 'string' ? payload.authHash : operationId,
      reservedAmount,
      settledAmount: 0n,
      refundAmount: reservedAmount,
      expiresAt: Number(expiresAt),
      state: 'claiming',
    })
    // A failed callback leaves the `claiming` row. The external authorization may have
    // committed before its acknowledgement was lost, so expiry recovery
    // must own the decision to reclaim it.
    await this.options.onClaim?.(operation)
    if (this.operations.get(operationId)?.state !== 'claiming') {
      throw new Error('payment claim ownership was reclaimed')
    }
    return this.store({ ...operation, state: 'claimed' })
  }

  async settlePayment(
    operation: PaymentOperation,
    input: PaymentSettlementInput,
  ): Promise<PaymentOperation> {
    const current = this.requireCurrent(operation)
    if (current.state === 'settled') {
      if (current.settledAmount !== input.amount) throw new Error('payment operation was settled twice')
      return current
    }
    if (current.state === 'settling') {
      if (current.settledAmount !== input.amount) throw new Error('payment operation has a different pending settlement')
      return this.flights.get(current.operationId) ?? this.recoverSettlement(current)
    }
    if (current.state !== 'claimed' && current.state !== 'executing' && current.state !== 'retained') {
      throw new Error(`cannot settle payment in state ${current.state}`)
    }
    validateSettlement(current, input)
    const settling = this.store({
      ...current,
      state: 'settling',
      settledAmount: input.amount,
      refundAmount: current.reservedAmount - input.amount,
    })
    return this.finish(settling, 'settled', () => this.options.onSettle?.(settling, input))
  }

  async beginPaymentExecution(operation: PaymentOperation): Promise<PaymentOperation> {
    const current = this.requireCurrent(operation)
    if (current.state === 'executing') return current
    if (current.state !== 'claimed') {
      throw new Error(`cannot begin payment execution in state ${current.state}`)
    }
    return this.store({ ...current, state: 'executing', executionStartedAt: this.now() })
  }

  async retainPayment(operation: PaymentOperation, reason: string): Promise<PaymentOperation> {
    const current = this.requireCurrent(operation)
    if (current.state === 'retained' || current.state === 'settling' || current.state === 'settled') {
      return current
    }
    if (current.state !== 'claimed' && current.state !== 'executing') {
      throw new Error(`cannot retain payment in state ${current.state}`)
    }
    return this.store({ ...current, state: 'retained', retentionReason: reason })
  }

  async releasePayment(operation: PaymentOperation, reason: string): Promise<PaymentOperation> {
    const current = this.requireCurrent(operation)
    if (current.state === 'released') return current
    if (current.state === 'releasing') {
      const flight = this.flights.get(current.operationId)
      if (flight) return flight
      const recovered = await this.reclaimPayment(current.operationId)
      if (recovered.state === 'not-found') {
        throw new Error('payment operation disappeared during release recovery')
      }
      return recovered
    }
    if (current.state !== 'claimed' && current.state !== 'executing') {
      throw new Error(`cannot release payment in state ${current.state}`)
    }
    const releasing = this.store({ ...current, state: 'releasing' })
    return this.finish(releasing, 'released', () => this.options.onRelease?.(releasing, reason))
  }

  async reclaimPayment(operationId: string): Promise<PaymentOperationRecoveryResult> {
    const current = this.operations.get(operationId)
    if (!current) {
      return {
        protocolVersion: PAYMENT_PROTOCOL_VERSION,
        operationId,
        state: 'not-found',
      }
    }
    if (current.state === 'reclaimed') return current
    if (current.state === 'executing' || current.state === 'retained') {
      throw new Error(`cannot reclaim payment in state ${current.state} without a usage receipt`)
    }
    const flight = this.flights.get(operationId)
    if (current.state === 'settling') return flight ?? this.recoverSettlement(current)
    if (current.state === 'releasing') {
      if (!this.options.onReclaim) throw new Error('payment release recovery is not configured')
      return flight ?? this.finish(current, 'released', () => this.options.onReclaim?.(current))
    }
    if (current.state !== 'claiming' && current.state !== 'claimed' && current.state !== 'reclaimable') {
      throw new Error(`cannot reclaim payment in state ${current.state}`)
    }
    if (flight) return flight
    if (current.expiresAt > this.now()) throw new Error('payment operation has not expired')
    // A claim whose callback is still running can no longer promote the operation once this state is stored.
    const reclaimable = this.store({ ...current, state: 'reclaimable' })
    return this.finish(reclaimable, 'reclaimed', () => this.options.onReclaim?.(reclaimable))
  }

  /** Ask the host what became of a settlement whose acknowledgement was lost. */
  private async recoverSettlement(settling: PaymentOperation): Promise<PaymentOperation> {
    if (!this.options.onReclaim) throw new Error('payment settlement recovery is not configured')
    return this.finish(settling, 'settled', () => this.options.onReclaim?.(settling))
  }

  /** Run the host's side of a step once and store its end. A step that fails keeps its state for recovery. */
  private async finish(
    operation: PaymentOperation,
    state: 'settled' | 'released' | 'reclaimed',
    effect: () => Promise<void> | undefined,
  ): Promise<PaymentOperation> {
    const flight = (async () => {
      await effect()
      return this.store({ ...operation, state })
    })()
    this.flights.set(operation.operationId, flight)
    try {
      return await flight
    } finally {
      this.flights.delete(operation.operationId)
    }
  }

  private store(operation: PaymentOperation): PaymentOperation {
    this.operations.set(operation.operationId, operation)
    return operation
  }

  get(operationId: string): PaymentOperation | undefined {
    const operation = this.operations.get(operationId)
    return operation ? { ...operation } : undefined
  }

  async getPaymentOperation(operationId: string): Promise<PaymentOperationRecoveryResult> {
    const operation = this.get(operationId)
    return operation ?? {
      protocolVersion: PAYMENT_PROTOCOL_VERSION,
      operationId,
      state: 'not-found',
    }
  }

  private requireCurrent(operation: PaymentOperation): PaymentOperation {
    const current = this.operations.get(operation.operationId)
    if (!current) throw new Error('payment operation was not found')
    if (current.protocolVersion !== operation.protocolVersion) {
      throw new Error('payment operation protocol version mismatch')
    }
    return current
  }
}

export function paymentNonceKey(payload: Record<string, unknown>): string {
  const commitment = String(payload.commitment ?? '').toLowerCase()
  const nonce = unsignedAmount(payload.nonce, 'nonce').toString()
  if (!commitment) throw new Error('payment commitment is required')
  return `${commitment}:${nonce}`
}

function unsignedAmount(value: unknown, name = 'amount'): bigint {
  const raw = typeof value === 'string'
    ? value
    : typeof value === 'number' && Number.isSafeInteger(value)
      ? String(value)
      : ''
  if (!/^\d+$/.test(raw)) throw new Error(`${name} is not an unsigned integer`)
  return BigInt(raw)
}

function validateSettlement(operation: PaymentOperation, input: PaymentSettlementInput): void {
  if (input.amount < 0n || input.amount > operation.reservedAmount) {
    throw new Error('settled amount must be between zero and the reserved amount')
  }
  if (!Number.isFinite(input.totalCostUsd) || input.totalCostUsd < 0) {
    throw new Error('settlement cost must be finite and non-negative')
  }
  if (!input.usage.budgetEnforced) throw new Error('sandbox usage receipt is not budget-enforced')
  if (input.basis !== 'usage-receipt' && input.basis !== 'quoted-ceiling') {
    throw new Error('payment settlement basis is invalid')
  }
}
