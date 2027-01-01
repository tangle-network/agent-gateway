import type { HonoRequest } from 'hono'

export class BodyTooLargeError extends Error {
  constructor(readonly bytes: number) {
    super('Request body is too large')
  }
}

/** Read a JSON body and stop at the limit, whatever length its header claims. */
export async function readJsonBody(request: HonoRequest, limit: number): Promise<unknown> {
  const claimed = Number.parseInt(request.header('Content-Length') ?? '0', 10)
  if (claimed > limit) throw new BodyTooLargeError(claimed)
  // A middleware in front of the gateway may have read the body. Hono kept it.
  if (request.raw.bodyUsed) {
    const read = await request.text()
    const size = new TextEncoder().encode(read).byteLength
    if (size > limit) throw new BodyTooLargeError(size)
    return JSON.parse(read)
  }

  const decoder = new TextDecoder()
  let text = ''
  let bytes = 0
  const reader = request.raw.body?.getReader()
  while (reader) {
    const { done, value } = await reader.read()
    if (done) break
    bytes += value.byteLength
    if (bytes > limit) {
      await reader.cancel().catch(() => undefined)
      throw new BodyTooLargeError(bytes)
    }
    text += decoder.decode(value, { stream: true })
  }
  text += decoder.decode()
  // Hono answers every later read of this body from its cache, and holds a promise there.
  Object.assign(request.bodyCache, { text: Promise.resolve(text) })
  return JSON.parse(text)
}
