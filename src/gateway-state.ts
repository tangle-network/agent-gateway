import type { GatewayState } from './dispatch'
import { isAtomicNonceStore, MemoryNonceStore } from './nonce-store'
import { MemoryPaymentRecoveryStore, assertPaymentRecoveryConfig } from './payment-recovery'
import { MemoryRateLimitStore, type RateLimitStore } from './rate-limit'
import type { CreateAgentGatewayConfig, GatewayConfig } from './types'
import { isX402AuthEnabled } from './verify'

/** Check one gateway's configuration and create the state its requests share. */
export function prepareGateway(inputConfig: CreateAgentGatewayConfig): { config: GatewayConfig; state: GatewayState } {
  if (typeof inputConfig.authorizeConsumer !== 'function') {
    throw new Error('createAgentGateway: authorizeConsumer must be an explicit authorization function')
  }
  let config: GatewayConfig = inputConfig.x402
    ? inputConfig
    : {
        ...inputConfig,
        x402: { operatorAddress: '', chainId: 0 },
      }
  const a2aConfig = config.a2a === false ? undefined : config.a2a
  // Production gateways must verify x402 signatures. Tests and local
  // dev can opt into the explicit demo path.
  if (!isX402AuthEnabled(config) && !config.verifyApiKey) {
    throw new Error(
      'createAgentGateway: verifySigner is required in production unless verifyApiKey is configured; ' +
        'configure x402.verifySigner or verifyApiKey. ' +
        'For tests, set x402.demoMode: true explicitly.',
    )
  }
  const maxOutputTokens = config.maxOutputTokens ?? 4096
  const defaultOutputTokens = config.defaultOutputTokens ?? 1024
  if (!Number.isSafeInteger(maxOutputTokens) || maxOutputTokens <= 0) {
    throw new Error('createAgentGateway: maxOutputTokens must be a positive integer')
  }
  if (
    !Number.isSafeInteger(defaultOutputTokens) ||
    defaultOutputTokens <= 0 ||
    defaultOutputTokens > maxOutputTokens
  ) {
    throw new Error(
      'createAgentGateway: defaultOutputTokens must be a positive integer no greater than maxOutputTokens',
    )
  }
  if (
    config.unauthenticatedInputTokenBound !== undefined &&
    (!Number.isSafeInteger(config.unauthenticatedInputTokenBound) ||
      config.unauthenticatedInputTokenBound < 0)
  ) {
    throw new Error(
      'createAgentGateway: unauthenticatedInputTokenBound must be a non-negative safe integer',
    )
  }
  if (
    config.continueOnDisconnect !== undefined &&
    typeof config.continueOnDisconnect !== 'function'
  ) {
    throw new Error('createAgentGateway: continueOnDisconnect must be a function')
  }
  if (config.inputTokenBound && isX402AuthEnabled(config) &&
      config.unauthenticatedInputTokenBound === undefined) {
    throw new Error(
      'createAgentGateway: inputTokenBound requires unauthenticatedInputTokenBound for x402 authentication',
    )
  }
  if (
    config.x402.currencyDecimals !== undefined &&
    (!Number.isInteger(config.x402.currencyDecimals) ||
      config.x402.currencyDecimals < 0 ||
      config.x402.currencyDecimals > 18)
  ) {
    throw new Error('createAgentGateway: x402.currencyDecimals must be an integer between 0 and 18')
  }
  const executionBudget = config.executionBudget
  for (const [name, value] of [
    ['maxReasoningTokens', executionBudget?.maxReasoningTokens],
    ['maxToolTokens', executionBudget?.maxToolTokens],
    ['maxToolCalls', executionBudget?.maxToolCalls ?? 8],
  ] as const) {
    if (value !== undefined && (!Number.isSafeInteger(value) || value < 0)) {
      throw new Error(`createAgentGateway: executionBudget.${name} must be a non-negative safe integer`)
    }
  }
  if (
    executionBudget?.maxProviderCostUsd !== undefined &&
    (!Number.isFinite(executionBudget.maxProviderCostUsd) || executionBudget.maxProviderCostUsd < 0)
  ) {
    throw new Error('createAgentGateway: executionBudget.maxProviderCostUsd must be finite and non-negative')
  }
  if (config.x402.paymentOperations && config.x402.paymentProtocolVersion === undefined) {
    throw new Error('createAgentGateway: paymentProtocolVersion must be explicit when durable payment operations are configured')
  }
  if (
    config.x402.authorizePayment &&
    config.x402.paymentProtocolVersion !== 2 &&
    !config.x402.demoMode
  ) {
    throw new Error(
      'createAgentGateway: production x402 version 1 cannot use authorizePayment; ' +
        'use paymentProtocolVersion: 2 with paymentOperations for durable payment ownership',
    )
  }
  if (config.x402.paymentProtocolVersion === 2 &&
      (!config.x402.paymentOperations || config.x402.paymentOperations.protocolVersion !== 2)) {
    throw new Error('createAgentGateway: payment protocol version 2 requires durable payment operations')
  }
  if (config.x402.paymentProtocolVersion === 1 && config.x402.paymentOperations) {
    throw new Error('createAgentGateway: version 1 cannot be combined with version 2 payment operations')
  }
  if (
    a2aConfig?.pushStore &&
    !config.x402.demoMode &&
    (!a2aConfig.webhookSecret || a2aConfig.webhookSecret.trim().length === 0)
  ) {
    throw new Error('createAgentGateway: production A2A push requires a webhookSecret')
  }
  const mppMethod = (config.mpp?.method ?? 'blueprintevm').toLowerCase()
  if (config.mpp?.authenticateCredential !== undefined &&
      typeof config.mpp.authenticateCredential !== 'function') {
    throw new Error('createAgentGateway: mpp.authenticateCredential must be a function')
  }
  if (config.mpp?.verifySigner !== undefined && typeof config.mpp.verifySigner !== 'function') {
    throw new Error('createAgentGateway: mpp.verifySigner must be a function')
  }
  const mppAuthenticator = typeof config.mpp?.authenticateCredential === 'function'
    ? config.mpp.authenticateCredential
    : typeof config.mpp?.verifySigner === 'function'
      ? config.mpp.verifySigner
      : undefined
  if (config.mpp?.charge && config.mpp.charge.protocolVersion !== 1) {
    throw new Error('createAgentGateway: unsupported MPP charge lifecycle version')
  }
  if (
    config.mpp?.charge &&
    mppMethod !== 'blueprintevm' &&
    !mppAuthenticator
  ) {
    throw new Error('createAgentGateway: generic MPP methods require credential authentication')
  }
  if (
    config.mpp &&
    mppMethod !== 'blueprintevm' &&
    mppAuthenticator &&
    !config.mpp.charge
  ) {
    throw new Error('createAgentGateway: generic MPP methods require a charge lifecycle')
  }
  if (config.mpp && mppMethod !== 'blueprintevm' && !mppAuthenticator) {
    throw new Error('createAgentGateway: generic MPP methods require credential authentication')
  }
  if (config.nonceStore && !isAtomicNonceStore(config.nonceStore)) {
    throw new Error('createAgentGateway: durable payment ownership requires an atomic nonce store')
  }
  const needsRecovery = config.x402.paymentProtocolVersion === 2 ||
    (mppMethod !== 'blueprintevm' && config.mpp?.charge !== undefined)
  if (needsRecovery && !config.paymentRecovery) {
    if (!config.x402.demoMode) {
      throw new Error('createAgentGateway: durable payment recovery is required in production')
    }
    config = {
      ...config,
      paymentRecovery: { store: new MemoryPaymentRecoveryStore() },
    }
  }
  if (config.paymentRecovery) assertPaymentRecoveryConfig(config.paymentRecovery)
  const rateLimitStore: RateLimitStore = config.rateLimitStore ?? new MemoryRateLimitStore()
  const state: GatewayState = {
    rateLimitStore,
    nonceStore: config.nonceStore ?? new MemoryNonceStore(),
    globalRateLimit: config.rateLimit ?? { limit: 60, windowSeconds: 60 },
    requiredScope: config.requiredScope ?? 'chat',
    maxLen: config.maxMessageLength ?? 8000,
    maxOutputTokens,
    defaultOutputTokens,
    maxReasoningTokens: config.executionBudget?.maxReasoningTokens,
    maxToolTokens: config.executionBudget?.maxToolTokens,
    maxToolCalls: config.executionBudget?.maxToolCalls ?? 8,
    maxProviderCostUsd: config.executionBudget?.maxProviderCostUsd,
    obs: config.observer,
  }
  return { config, state }
}
