import type { ApiKeyInfo, ApiKeyGatewayConfig, GatewayConfig, SandboxUsageReceipt } from './types'

/** An agent whose turns its host saves and runs itself. */
export interface HostAgent {
  /** The agent's permanent id. */
  id: string
  /** Never sent to a caller. Name an owner in `description.owned_by`. */
  ownerId: string
  /** The name in the address, and the `model` of every answer. */
  slug: string
  /** Zero, which sells nothing, unless the host sets a price. */
  pricePerTokenUsd?: number
  platformFeePercent?: number
  /** More fields of the agent's public description. */
  description?: Record<string, unknown>
}

/** One earlier message, when the client sent the conversation again. */
export interface HostMessage {
  role: 'user' | 'assistant'
  content: string
}

export interface HostTurnRequest {
  agent: HostAgent
  /** The verified key. Null when a payment, not a key, let the caller in. */
  key: ApiKeyInfo | null
  consumerId: string
  requestId: string
  /** The caller's `Idempotency-Key`, or a new UUID. The host answers one turn once. */
  turnId: string
  /** The conversation to continue, from `X-Tangle-Thread-Id`. */
  threadId?: string
  /** The new message, exactly as it was sent. */
  message: string
  /** What the client sent before it, oldest first. The host decides which saved conversation this is, if any. */
  history: HostMessage[]
  /** The client's own system or developer text. The host decides what it may do. */
  instructions?: string
  /** OpenAI's `store`, when the client sent it. */
  store?: boolean
  /**
   * The most the answer may write: the client's limit, within the gateway's own. A request that costs money always has one, and it is
   * what the payment was checked for. The gateway cannot apply it to a run it does not hold.
   */
  maxOutputTokens?: number
  stream: boolean
  /** Ends when the caller hangs up, unless the gateway continues on disconnect. */
  signal: AbortSignal
}

export type HostTurnEvent =
  | { type: 'text'; delta: string }
  /** Work without words. It keeps a paid run's lease alive. */
  | { type: 'activity' }
  /** The last event. Leave `usage` out when it is not known: the gateway never estimates it here. */
  | {
      type: 'finish'
      reason?: 'stop' | 'length' | 'content_filter'
      usage?: SandboxUsageReceipt
      fields?: Record<string, unknown>
    }

/** A turn the host accepted and saved. The gateway sends nothing before it has one. */
export interface HostTurn {
  threadId: string
  /**
   * True when this turn was already taken by an earlier request and this one only reads its answer. The earlier request pays for it,
   * so this one records no usage and gets its own payment back. A host whose agents cost money must always say true or false.
   */
  replayed?: boolean
  /** Where a person opens the conversation. */
  url?: string
  /** More headers, sent with the first byte. */
  headers?: Record<string, string>
  events: AsyncIterable<HostTurnEvent>
}

type Shared = Omit<GatewayConfig,
  'a2a' | 'conversationMode' | 'getSandbox' | 'maxMessageLength' | 'mpp' | 'resolveAgent' | 'verifyApiKey' | 'x402'>

interface HostHooks {
  /**
   * The agent at an address, for this key. Return null both when there is none and when this caller may not know of it:
   * the two answers are the same 404. A key is present only after it was verified.
   */
  resolveAgent: (slug: string, key: ApiKeyInfo | null) => Promise<HostAgent | null>
  /** The agents this key can ask. Without it there is no `GET /models`. */
  listAgents?: (key: ApiKeyInfo) => Promise<HostAgent[]>
  /** Save the message and start the answer. Throw a `GatewayRefusal` to refuse: it says that nothing ran, and frees the payment. */
  openTurn: (request: HostTurnRequest) => Promise<HostTurn>
  /** Largest request body, counted as it arrives. Defaults to 128 KB. */
  maxBodyBytes?: number
}

/** Configuration of `createHostGateway`. Payment stays off unless `x402` or `mpp` is set. */
export type HostGatewayConfig = Shared & HostHooks & (
  | Pick<ApiKeyGatewayConfig, 'mpp' | 'verifyApiKey' | 'x402'>
  | Pick<GatewayConfig, 'mpp' | 'verifyApiKey' | 'x402'>
)
