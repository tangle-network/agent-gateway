/**
 * API key management — create, list, verify, revoke.
 *
 * The gateway package provides:
 * - Types and interfaces (ApiKeyStore)
 * - A Hono router for CRUD (createApiKeyRoutes)
 * - A verifyApiKey function that checks against the store
 *
 * Apps can use SqlApiKeyStore or provide a store for another database.
 */

import { Hono } from 'hono'
import type {
  ApiKeyRequestClaimInput,
  ApiKeyRequestClaimResult,
  PaymentResult,
} from './types'

// --- Types ---

export interface ApiKey {
  id: string
  userId: string
  name: string
  keyHash: string
  keyPrefix: string
  scopes: string[]
  rateLimit: number      // requests per rolling minute
  dailyLimit: number     // requests per UTC day
  spendingLimitCents: number | null  // max spend in cents (null = unlimited)
  spentCents: number     // running total spent
  lastUsedAt: Date | null
  expiresAt: Date | null
  createdAt: Date
}

export interface ApiKeyCreateRequest {
  name: string
  scopes?: string[]
  rateLimit?: number
  dailyLimit?: number
  spendingLimitCents?: number
  expiresAt?: string
}

export interface ApiKeyUpdate {
  name?: string
  scopes?: string[]
}

/** Persistent storage contract for API keys. */
export interface ApiKeyStore {
  create(userId: string, data: {
    name: string
    keyHash: string
    keyPrefix: string
    scopes: string[]
    rateLimit: number
    dailyLimit: number
    spendingLimitCents: number | null
    expiresAt: Date | null
  }): Promise<ApiKey>

  list(userId: string): Promise<Omit<ApiKey, 'keyHash'>[]>

  findByHash(keyHash: string): Promise<ApiKey | null>

  delete(userId: string, keyId: string): Promise<boolean>

  /** Rename a key or replace its scopes. Returns the updated key, or null when the owner has no such key. */
  update?(userId: string, keyId: string, changes: ApiKeyUpdate): Promise<Omit<ApiKey, 'keyHash'> | null>

  /**
   * End a key now and keep its row as the audit record. Returns false when the owner has no such key.
   * An already-ended key keeps its earlier expiry.
   */
  expire?(userId: string, keyId: string, at?: Date): Promise<boolean>

  recordUsage(keyId: string, costCents: number, requestId?: string): Promise<void>

  /** Atomically count one request against the key's minute and daily limits. */
  claimRequest?(
    keyId: string,
    requestId: string,
    requestedAt?: Date,
    reservationCents?: number,
  ): Promise<ApiKeyRequestClaimResult>
}

const API_KEY_CONSUMER_PREFIX = 'apikey:'

/** Convert a gateway USD settlement to the store's conservative whole cents. */
export function apiKeySettlementCostCents(costUsd: number): number {
  if (!Number.isFinite(costUsd) || costUsd < 0) {
    throw new TypeError('API key settlement cost must be a non-negative USD amount')
  }
  const rawCents = costUsd * 100
  const nearestCent = Math.round(rawCents)
  const tolerance = Number.EPSILON * Math.max(1, Math.abs(rawCents)) * 4
  const normalizedCents = Math.abs(rawCents - nearestCent) <= tolerance
    ? nearestCent
    : rawCents
  const costCents = Math.ceil(normalizedCents)
  if (!Number.isSafeInteger(costCents)) {
    throw new TypeError('API key settlement cost exceeds the cents range')
  }
  return costCents
}

/** Build the gateway settlement callback for an API-key store. */
export function createApiKeyUsageSettlement(
  store: Pick<ApiKeyStore, 'recordUsage'>,
): (payment: PaymentResult, costUsd: number) => Promise<void> {
  return async (payment, costUsd) => {
    if (
      payment.method !== 'apikey'
      || !payment.consumerId.startsWith(API_KEY_CONSUMER_PREFIX)
    ) {
      throw new TypeError('Unsupported API key settlement identity')
    }
    const keyId = payment.consumerId.slice(API_KEY_CONSUMER_PREFIX.length)
    if (!keyId) throw new TypeError('API key settlement key id is missing')
    await store.recordUsage(
      keyId,
      apiKeySettlementCostCents(costUsd),
      payment.requestId,
    )
  }
}

/** Connect a durable API-key store to the gateway request-claim callback. */
export function createApiKeyRequestClaim(
  store: { claimRequest: NonNullable<ApiKeyStore['claimRequest']> },
): (input: ApiKeyRequestClaimInput) => Promise<ApiKeyRequestClaimResult> {
  return (input) => store.claimRequest(
    input.keyInfo.keyId,
    input.requestId,
    input.requestedAt,
    input.reservationCents,
  )
}

export class ApiKeyRequestLimitExceededError extends Error {
  readonly code = 'api_key.request_limit_exceeded'

  constructor(readonly claim: ApiKeyRequestClaimResult) {
    super(`API key ${claim.reason ?? 'request'} limit exceeded`)
    this.name = 'ApiKeyRequestLimitExceededError'
  }
}

export class ApiKeyRequestClaimUnavailableError extends Error {
  readonly code = 'api_key.request_claim_unavailable'

  constructor(message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'ApiKeyRequestClaimUnavailableError'
  }
}

// --- Key generation ---

export interface MintedApiKey {
  /** The secret. Show it once; store only `hash`. */
  raw: string
  /** SHA-256 hex of `raw`, the value stores look keys up by. */
  hash: string
  /** The prefix plus the first 8 hex characters, safe to display. */
  prefix: string
}

function generateRawKey(prefix: string): string {
  const bytes = new Uint8Array(16)
  crypto.getRandomValues(bytes)
  const hex = Array.from(bytes).map(b => b.toString(16).padStart(2, '0')).join('')
  return `${prefix}${hex}`
}

/** SHA-256 hex of a raw key, as `findByHash` expects. */
export async function hashApiKey(raw: string): Promise<string> {
  const encoded = new TextEncoder().encode(raw)
  const digest = await crypto.subtle.digest('SHA-256', encoded)
  return Array.from(new Uint8Array(digest)).map(b => b.toString(16).padStart(2, '0')).join('')
}

/**
 * Mint a key outside the CRUD routes, for flows that issue a key before it is stored
 * (a pairing flow stores `hash` and returns `raw` to the agent once).
 */
export async function mintApiKey(prefix = 'ak_'): Promise<MintedApiKey> {
  const raw = generateRawKey(prefix)
  return { raw, hash: await hashApiKey(raw), prefix: raw.slice(0, prefix.length + 8) }
}

// --- Verification ---

export async function verifyApiKeyFromStore(
  authHeader: string,
  store: ApiKeyStore,
  prefix = 'ak_',
): Promise<{ key: ApiKey; keyId: string; consumerId: string; ownerId: string; scopes: string[]; rateLimitPerMinute: number; dailyLimit: number; spendingLimitCents: number | null } | null> {
  const bearerPrefix = `Bearer ${prefix}`
  if (!authHeader.startsWith(bearerPrefix)) return null

  const rawKey = authHeader.slice(7) // strip "Bearer "
  const keyHash = await hashApiKey(rawKey)
  const key = await store.findByHash(keyHash)
  if (!key) return null

  // Check expiry
  if (key.expiresAt && key.expiresAt < new Date()) return null

  // Check spending limit
  if (key.spendingLimitCents !== null && key.spentCents >= key.spendingLimitCents) return null

  return {
    key,
    consumerId: `apikey:${key.id}`,
    keyId: key.id,
    ownerId: key.userId,
    scopes: key.scopes,
    rateLimitPerMinute: key.rateLimit,
    dailyLimit: key.dailyLimit,
    spendingLimitCents: key.spendingLimitCents,
  }
}

// --- CRUD Routes ---

export interface ApiKeyRoutesConfig {
  store: ApiKeyStore
  /** Get the authenticated user ID from the request. Return null if not authenticated. */
  getAuthUserId: (request: Request) => Promise<string | null>
  /** Key prefix (default: "ak_") */
  prefix?: string
  /** Valid scopes for this agent (default: ["chat"]) */
  validScopes?: string[]
  /** Prerequisites callers must explicitly include when requesting a scope. */
  scopeDependencies?: Readonly<Record<string, readonly string[]>>
  /** Scopes that require an explicit finite future expiry when issued. */
  requireExpiryForScopes?: readonly string[]
}

function positiveInteger(value: unknown, fallback: number): number | null {
  if (value === undefined) return fallback
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
    ? value
    : null
}

export function createApiKeyRoutes(config: ApiKeyRoutesConfig) {
  const router = new Hono()
  const prefix = config.prefix ?? 'ak_'
  const validScopes = config.validScopes ?? ['chat']
  if (validScopes.length === 0) throw new TypeError('At least one API key scope is required')
  const configuredDependencies = config.scopeDependencies ?? {}
  const prototype = Object.getPrototypeOf(configuredDependencies)
  // A literal __proto__ entry changes the prototype instead of defining a scope.
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError('API key scope dependencies must be a plain record')
  }
  const dependencies = new Map(Object.entries(configuredDependencies))
  for (const [scope, required] of dependencies) {
    if (!validScopes.includes(scope) || [...required].some(value => !validScopes.includes(value))) {
      throw new TypeError(`API key scope dependencies must use configured scopes: ${scope}`)
    }
  }
  if (config.requireExpiryForScopes !== undefined && !Array.isArray(config.requireExpiryForScopes)) {
    throw new TypeError('API key expiry requirements must be an array of configured scopes')
  }
  const expiryScopes = new Set(config.requireExpiryForScopes ?? [])
  if ([...expiryScopes].some(scope => !validScopes.includes(scope))) {
    throw new TypeError('API key expiry requirements must use configured scopes')
  }
  const defaultScope = validScopes.includes('chat') ? 'chat' : validScopes[0]

  // List keys
  router.get('/', async (c) => {
    const userId = await config.getAuthUserId(c.req.raw)
    if (!userId) return c.json({ error: 'Unauthorized' }, 401)

    const keys = await config.store.list(userId)
    return c.json({ keys })
  })

  // Create key
  router.post('/', async (c) => {
    const userId = await config.getAuthUserId(c.req.raw)
    if (!userId) return c.json({ error: 'Unauthorized' }, 401)

    let input: unknown
    try {
      input = await c.req.json()
    } catch {
      return c.json({ error: 'body must be valid JSON' }, 400)
    }
    if (!input || typeof input !== 'object' || Array.isArray(input)) {
      return c.json({ error: 'body must be a JSON object' }, 400)
    }
    const body = input as Record<string, unknown>
    const name = typeof body.name === 'string' ? body.name.trim() : ''
    if (!name) return c.json({ error: 'name is required' }, 400)

    if (body.scopes !== undefined && !Array.isArray(body.scopes)) {
      return c.json({ error: 'scopes must be an array' }, 400)
    }
    const requestedScopes = Array.isArray(body.scopes) ? body.scopes : [defaultScope]
    const scopes = [...new Set(requestedScopes.filter(
      (scope): scope is string => typeof scope === 'string' && validScopes.includes(scope),
    ))]
    if (scopes.length === 0) scopes.push(defaultScope)
    for (const scope of scopes) {
      const missing = (dependencies.get(scope) ?? []).filter(required => !scopes.includes(required))
      if (missing.length) {
        return c.json({ error: `${scope} requires ${missing.join(', ')}`, code: 'api_key.scope_dependency', scope, missingScopes: missing }, 400)
      }
    }

    const rateLimit = positiveInteger(body.rateLimit, 60)
    if (rateLimit === null) return c.json({ error: 'rateLimit must be a positive integer' }, 400)
    const dailyLimit = positiveInteger(body.dailyLimit, 1_000)
    if (dailyLimit === null) return c.json({ error: 'dailyLimit must be a positive integer' }, 400)

    let spendingLimitCents: number | null = null
    if (body.spendingLimitCents !== undefined) {
      if (
        typeof body.spendingLimitCents !== 'number'
        || !Number.isSafeInteger(body.spendingLimitCents)
        || body.spendingLimitCents < 0
      ) {
        return c.json({ error: 'spendingLimitCents must be a non-negative integer' }, 400)
      }
      spendingLimitCents = body.spendingLimitCents
    }

    let expiresAt: Date | null = null
    if (body.expiresAt !== undefined) {
      if (typeof body.expiresAt !== 'string') {
        return c.json({ error: 'expiresAt must be a valid date string' }, 400)
      }
      expiresAt = new Date(body.expiresAt)
      if (Number.isNaN(expiresAt.getTime())) {
        return c.json({ error: 'expiresAt must be a valid date string' }, 400)
      }
    }

    const { raw: rawKey, hash: keyHash, prefix: keyPrefix } = await mintApiKey(prefix)

    if (scopes.some(scope => expiryScopes.has(scope)) && (!expiresAt || Math.floor(expiresAt.getTime() / 1000) * 1000 <= Date.now())) {
      return c.json({ error: 'These scopes require a future expiresAt', code: 'api_key.expiry_required' }, 400)
    }

    const created = await config.store.create(userId, {
      name,
      keyHash,
      keyPrefix,
      scopes,
      rateLimit,
      dailyLimit,
      spendingLimitCents,
      expiresAt,
    })

    return c.json({
      key: rawKey,
      id: created.id,
      name: created.name,
      keyPrefix: created.keyPrefix,
      scopes: created.scopes,
      rateLimit: created.rateLimit,
      dailyLimit: created.dailyLimit,
      spendingLimitCents: created.spendingLimitCents,
      expiresAt: created.expiresAt,
      _notice: 'Store this key securely. It will not be shown again.',
    }, 201)
  })

  // Delete key
  router.delete('/:keyId', async (c) => {
    const userId = await config.getAuthUserId(c.req.raw)
    if (!userId) return c.json({ error: 'Unauthorized' }, 401)

    const deleted = await config.store.delete(userId, c.req.param('keyId'))
    if (!deleted) return c.json({ error: 'API key not found' }, 404)

    return c.json({ deleted: true })
  })

  return router
}
