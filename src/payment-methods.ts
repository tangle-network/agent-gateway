import type { GatewayConfig } from './types'
import { isApiKeyAuthEnabled, isMppAuthEnabled, isX402AuthEnabled } from './verify'

/** How a caller can pay or prove itself, as discovery lists it. */
export function paymentMethods(config: GatewayConfig): Array<Record<string, unknown>> {
  const methods: Array<Record<string, unknown>> = []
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
      method: config.mpp!.method ?? 'blueprintevm',
    })
  }
  if (isApiKeyAuthEnabled(config)) {
    methods.push({ type: 'api_key', prefix: config.apiKeyPrefix ?? 'sk_agent_' })
  }
  return methods
}
