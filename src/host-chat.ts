import { GatewayRefusal } from './refusal'
import type { HostMessage } from './host-types'

export interface HostChat {
  model?: string
  message: string
  history: HostMessage[]
  instructions?: string
  store?: boolean
  stream: boolean
  includeUsage: boolean
  maxOutputTokens?: number
}

/** Read a JSON body and stop at the limit, whatever length its header claims. */
export async function readJson(request: Request, limit: number): Promise<Record<string, unknown>> {
  if (request.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase() !== 'application/json') {
    throw new GatewayRefusal(415, 'invalid_content_type', 'Send application/json.')
  }
  const chunks: Uint8Array[] = []
  let size = 0
  const reader = request.body?.getReader()
  while (reader) {
    const { done, value } = await reader.read()
    if (done) break
    size += value.byteLength
    if (size > limit) {
      await reader.cancel().catch(() => undefined)
      throw new GatewayRefusal(413, 'body_too_large', 'Request body is too large.')
    }
    chunks.push(value)
  }
  const bytes = new Uint8Array(size)
  let at = 0
  for (const chunk of chunks) { bytes.set(chunk, at); at += chunk.byteLength }
  let body: unknown
  try { body = JSON.parse(new TextDecoder().decode(bytes)) } catch {
    throw new GatewayRefusal(400, 'invalid_json', 'Send valid JSON.')
  }
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    throw new GatewayRefusal(400, 'invalid_json', 'Send a JSON object.')
  }
  return body as Record<string, unknown>
}

const unsupported = (message: string) => new GatewayRefusal(400, 'unsupported_request', message)

/** A message's words. A part that is not text is refused, not dropped: an answer that ignored it would look complete. */
function wordsOf(content: unknown): string {
  if (typeof content === 'string') return content
  if (!Array.isArray(content) || !content.length) throw unsupported('Each message needs text content.')
  return content.map((part) => {
    const candidate = part as { type?: unknown; text?: unknown } | null
    if (candidate?.type !== 'text' || typeof candidate.text !== 'string') {
      throw unsupported('This address reads text messages only.')
    }
    return candidate.text
  }).join('')
}

/** Read an OpenAI chat request. What this address cannot do is refused by name. Sampling settings are not used. */
export function readChat(body: Record<string, unknown>): HostChat {
  const flag = (name: string) => {
    const value = body[name]
    if (value !== undefined && value !== null && typeof value !== 'boolean') throw unsupported(`${name} must be a boolean.`)
    return typeof value === 'boolean' ? value : undefined
  }
  if (body.model !== undefined && typeof body.model !== 'string') throw unsupported('model must be a string.')
  for (const name of ['tools', 'functions']) {
    const value = body[name]
    if (value != null && !(Array.isArray(value) && !value.length)) {
      throw unsupported('This agent works with its own tools. Leave out ' + name + '.')
    }
  }
  if (body.n != null && body.n !== 1) throw unsupported('Ask for one answer at a time.')
  const format = body.response_format as { type?: unknown } | null | undefined
  if (format != null && format.type !== 'text') throw unsupported('Ask for the format you want in the message. response_format is not supported.')
  const limit = body.max_completion_tokens ?? body.max_tokens ?? undefined
  if (limit !== undefined && (!Number.isSafeInteger(limit) || Number(limit) <= 0)) throw unsupported('max_tokens must be a positive integer.')

  if (!Array.isArray(body.messages) || !body.messages.length) throw unsupported('Send at least one message.')
  const instructions: string[] = []
  const spoken: HostMessage[] = []
  for (const item of body.messages) {
    const message = item as { role?: unknown; content?: unknown; tool_calls?: unknown } | null
    if (message?.role === 'system' || message?.role === 'developer') instructions.push(wordsOf(message.content))
    else if ((message?.role === 'user' || message?.role === 'assistant') && !message.tool_calls) {
      spoken.push({ role: message.role, content: wordsOf(message.content) })
    } else throw unsupported('Messages come from system, user or assistant, and carry no tool calls.')
  }
  const last = spoken.pop()
  if (last?.role !== 'user' || !last.content.trim()) throw unsupported('The last message must be from the user, with text.')
  const store = flag('store')
  const options = body.stream_options as { include_usage?: unknown } | null | undefined
  return {
    ...(typeof body.model === 'string' ? { model: body.model } : {}),
    message: last.content,
    history: spoken,
    ...(instructions.length ? { instructions: instructions.join('\n\n') } : {}),
    ...(store !== undefined ? { store } : {}),
    stream: flag('stream') === true,
    includeUsage: options?.include_usage === true,
    ...(limit !== undefined ? { maxOutputTokens: Number(limit) } : {}),
  }
}
