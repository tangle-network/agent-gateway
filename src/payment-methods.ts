import { mppMethod } from './chat-refusal'
import type { GatewayConfig } from './types'
import { isApiKeyAuthEnabled, isMppAuthEnabled, isX402AuthEnabled } from './verify'

interface PaymentMethodListing {
  type: 'x402' | 'mpp' | 'api_key'
  [detail: string]: unknown
}

/** How a caller can pay or prove itself, as discovery lists it. */
export function paymentMethods(config: GatewayConfig): PaymentMethodListing[] {
  const methods: PaymentMethodListing[] = []
  if (isX402AuthEnabled(config)) {
    methods.push({
      type: 'x402',
      operator: config.x402.operatorAddress,
      chain_id: config.x402.chainId,
      credits_contract: config.x402.creditsAddress,
    })
  }
  if (isMppAuthEnabled(config)) {
    methods.push({
      type: 'mpp',
      realm: config.mpp!.realm,
      method: mppMethod(config),
    })
  }
  if (isApiKeyAuthEnabled(config)) {
    methods.push({ type: 'api_key', prefix: config.apiKeyPrefix ?? 'sk_agent_' })
  }
  return methods
}
