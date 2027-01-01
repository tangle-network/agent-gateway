/** Send one server-sent event. Its id is the cursor that a reconnecting client sends back. */
export type SendEvent = (data: unknown, id?: string) => void

/**
 * The body of an event stream that stays open until `run` has ended, with a comment every 15 seconds so that no proxy
 * closes it. What `run` sends after the client left goes nowhere, so a run never fails because of its reader.
 */
export function eventStream(
  run: (send: SendEvent) => Promise<void>,
  onHangUp?: () => void,
): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder()
  let listening = true
  return new ReadableStream<Uint8Array>({
    async start(controller) {
      const write = (text: string) => {
        if (listening && controller.desiredSize !== null) controller.enqueue(encoder.encode(`${text}\n\n`))
      }
      const keepalive = setInterval(() => write(': keep-alive'), 15_000)
      try {
        await run((data, id) => {
          const cursor = id && !/[\r\n]/.test(id) ? `id: ${id}\n` : ''
          write(`${cursor}data: ${typeof data === 'string' ? data : JSON.stringify(data)}`)
        })
      } finally {
        clearInterval(keepalive)
        if (listening && controller.desiredSize !== null) controller.close()
        listening = false
      }
    },
    cancel() {
      listening = false
      onHangUp?.()
    },
  })
}
