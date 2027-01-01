import type { Context } from 'hono'

import { mppChallenge, refuse } from './chat-refusal'
import type { Caller } from './dispatch-authorization'
import { maximumBillableInputTokens, requiredX402Amount } from './dispatch-pricing'
import type { AuthorizedRequest, GatewayState } from './dispatch-types'
import type { ChatMessage, GatewayConfig, SandboxExecutionBudget } from './types'
import { isX402AuthEnabled } from './verify'

/** What a quote is about. */
interface QuotedRequest extends Pick<AuthorizedRequest, 'agent' | 'maxOutputTokens'> {
  messages: ChatMessage[]
}

interface InputQuote {
  messageInputBound: number
  executionBudget: SandboxExecutionBudget
  requiredPaymentAmount: bigint
}

function quote(
  c: Context,
  config: GatewayConfig,
  state: GatewayState,
  { agent, maxOutputTokens }: QuotedRequest,
  inputTokens: number,
  messageInputBound: number,
): InputQuote | Response {
  const maxProviderCostUsd = state.maxProviderCostUsd ??
    (inputTokens + maxOutputTokens) * agent.pricePerTokenUsd
  const executionBudget: SandboxExecutionBudget = {
    maxInputTokens: inputTokens,
    maxOutputTokens,
    ...(state.maxReasoningTokens !== undefined ? { maxReasoningTokens: state.maxReasoningTokens } : {}),
    ...(state.maxToolTokens !== undefined ? { maxToolTokens: state.maxToolTokens } : {}),
    maxToolCalls: state.maxToolCalls,
    maxProviderCostUsd,
  }
  try {
    const requiredPaymentAmount = requiredX402Amount(
      agent.pricePerTokenUsd,
      inputTokens,
      maxOutputTokens,
      config.x402.currencyDecimals,
      state.maxReasoningTokens,
      state.maxToolTokens,
      maxProviderCostUsd,
    )
    return { messageInputBound, executionBudget, requiredPaymentAmount }
  } catch {
    return unavailable(c, 'Agent payment configuration is invalid', 'invalid_payment_configuration')
  }
}

function unavailable(c: Context, message: string, code = 'invalid_input_token_bound'): Response {
  return refuse(c, 503, { message, type: 'server_error', code })
}

export function initialInputQuote(
  c: Context,
  config: GatewayConfig,
  state: GatewayState,
  request: QuotedRequest,
): InputQuote | Response {
  const messageInputBound = maximumBillableInputTokens(request.agent, request.messages)
  const staticInputBound = config.unauthenticatedInputTokenBound
  if (
    staticInputBound !== undefined &&
    (!Number.isSafeInteger(staticInputBound) || staticInputBound < 0)
  ) {
    return unavailable(c, 'Agent unauthenticated input token bound is invalid')
  }
  if (config.inputTokenBound && isX402AuthEnabled(config) && staticInputBound === undefined) {
    return unavailable(c, 'Agent input token bound requires an unauthenticated conservative bound')
  }
  return quote(c, config, state, request, Math.max(messageInputBound, staticInputBound ?? 0), messageInputBound)
}

function paymentAmount(payload: Record<string, unknown> | null): bigint | undefined {
  const raw = payload?.amount ?? payload?.value
  if (raw === undefined) return undefined
  try {
    return BigInt(String(raw))
  } catch {
    return undefined
  }
}

export async function resolveAuthorizedInputQuote(
  c: Context,
  config: GatewayConfig,
  state: GatewayState,
  request: QuotedRequest & Caller & Pick<AuthorizedRequest, 'requestId' | 'threadId'>,
  initial: InputQuote,
): Promise<InputQuote | Response> {
  if (!config.inputTokenBound) return initial

  const { agent, messages, requestId, threadId, consumerId, paymentMethod, keyInfo } = request
  let configuredBound: number
  try {
    configuredBound = await config.inputTokenBound({
      agent,
      messages,
      requestId,
      ...(threadId ? { threadId } : {}),
      consumerId,
      paymentMethod,
      ...(keyInfo?.keyId ? { keyId: keyInfo.keyId } : {}),
      ...(keyInfo?.ownerId ? { ownerId: keyInfo.ownerId } : {}),
    })
  } catch {
    return unavailable(c, 'Agent input token bound is unavailable', 'input_token_bound_unavailable')
  }
  if (!Number.isSafeInteger(configuredBound) || configuredBound < initial.messageInputBound) {
    return unavailable(c, 'Agent input token bound is invalid')
  }

  const resolved = quote(c, config, state, request, configuredBound, initial.messageInputBound)
  if (resolved instanceof Response) return resolved

  const requiresAmountCheck = paymentMethod === 'x402' ||
    (paymentMethod === 'mpp' && request.mppMethod === 'blueprintevm')
  if (!requiresAmountCheck) return resolved

  const signedAmount = paymentAmount(request.paymentPayload)
  if (signedAmount !== undefined && signedAmount >= resolved.requiredPaymentAmount) return resolved

  return refuse(c, 402, {
    message: 'Payment does not cover the complete provider input bound',
    type: 'payment_required',
    code: 'insufficient_payment',
    required_amount: resolved.requiredPaymentAmount.toString(),
    currency_decimals: config.x402.currencyDecimals ?? 6,
    max_output_tokens: request.maxOutputTokens,
  }, {
    'X-Request-Id': requestId,
    ...(paymentMethod === 'x402' ? { 'X-Payment-Required': 'spendauth' } : mppChallenge(config)),
  })
}
