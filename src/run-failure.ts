import { type AuthorizedRequest, releasePaymentAfterFailure } from './dispatch'
import { errorText } from './error-text'
import type { GatewayObserver } from './observer'
import { logReleaseFailure, requestContext } from './request-log'
import { SandboxStreamError } from './sandbox-stream-error'
import type { GatewayConfig, SandboxUsageReceipt } from './types'

/** Tell the observer about a run that failed. An observer that fails too changes nothing for the caller. */
export async function reportRunError(
  obs: GatewayObserver | undefined,
  authz: AuthorizedRequest,
  error: unknown,
): Promise<void> {
  try {
    await obs?.onStreamError?.(requestContext(authz), {
      consumerId: authz.consumerId,
      errorMessage: errorText(error),
    })
  } catch (observerError) {
    console.error(`[agent-gateway] stream observer failed for ${authz.requestId}:`, errorText(observerError))
  }
}

/** Give back what a failed run did not earn. */
export function releaseFailedRun(
  authz: AuthorizedRequest,
  config: GatewayConfig,
  error: unknown,
  workObserved: boolean,
  usage?: SandboxUsageReceipt,
): Promise<void> {
  return logReleaseFailure(authz, releasePaymentAfterFailure(
    authz,
    config,
    errorText(error),
    workObserved || usage !== undefined,
    error instanceof SandboxStreamError ? usage : undefined,
  ))
}

/** The headers that let a caller find its payment again. */
export function paymentHeaders(authz: AuthorizedRequest): Record<string, string> {
  return {
    ...(authz.mppChargeOperation ? { 'Payment-Receipt': authz.mppChargeOperation.receipt } : {}),
    ...(authz.paymentRecoveryId ? { 'X-Payment-Operation-Id': authz.paymentRecoveryId } : {}),
  }
}
