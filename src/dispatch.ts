/**
 * Stable dispatch surface shared by the OpenAI-compatible and A2A handlers.
 * Each implementation lives in the module that owns its state transitions.
 */

export type {
  A2ADispatchEvent,
  AuthorizedRequest,
  GatewayState,
  PaymentClaimHooks,
  SettleAndRecordOptions,
} from './dispatch-types'

export {
  maximumBillableInputTokens,
  requiredX402Amount,
} from './dispatch-pricing'

export { authenticateAndGuard } from './dispatch-authorization'

export {
  beginPaymentExecution,
  claimPayment,
  markPaymentExecutionStarted,
  reclaimPayment,
  releasePayment,
  releasePaymentAfterFailure,
  renewPaymentExecution,
} from './dispatch-payment'

export {
  buildGatewaySandboxContext,
  dispatchSandboxStreamRich,
  SandboxStreamError,
} from './dispatch-sandbox'

export { settleAndRecord } from './dispatch-settlement'
