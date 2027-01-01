import type { Context } from 'hono'
import type { ContentfulStatusCode } from 'hono/utils/http-status'

import type { GatewayConfig } from './types'

/** Refuse a request in the error shape of the chat API. */
export function refuse(
  c: Context,
  status: ContentfulStatusCode,
  error: { message: string; type: string; code?: string; [detail: string]: unknown },
  headers: Record<string, string> = {},
): Response {
  return c.json({ error }, { status, headers })
}

export function mppMethod(config: GatewayConfig): string {
  return config.mpp?.method ?? 'blueprintevm'
}

/** The header that asks for an MPP payment. */
export function mppChallenge(config: GatewayConfig): Record<string, string> {
  return config.mpp
    ? { 'WWW-Authenticate': `Payment realm="${config.mpp.realm}", method="${mppMethod(config)}"` }
    : {}
}
