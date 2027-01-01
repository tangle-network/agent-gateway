import { eventStream, type SendEvent } from './event-stream'
import type {
  ChatCompletion,
  ChatCompletionChunk,
  ChatCompletionUsage,
  GatewayConfig,
  SandboxUsageReceipt,
} from './types'

interface Caller {
  /** Aborts when the caller hangs up, unless the host lets runs go on without one. */
  signal: AbortSignal
  hangUp: () => void
  /** End the run whatever the host allows. */
  stop: () => void
  /** Stop listening to the request once it is answered. */
  release: () => void
}

export function followCaller(request: Request, config: GatewayConfig): Caller {
  const controller = new AbortController()
  const hangUp = () => { if (!config.continueOnDisconnect) controller.abort() }
  if (request.signal.aborted) hangUp()
  else request.signal.addEventListener('abort', hangUp, { once: true })
  return {
    signal: controller.signal,
    hangUp,
    stop: () => controller.abort(),
    release: () => request.signal.removeEventListener('abort', hangUp),
  }
}

/** Answer as an event stream. A host that keeps runs going gets a promise for the end of this one. */
export function streamAnswer(
  config: GatewayConfig,
  caller: Caller,
  headers: Record<string, string>,
  run: (send: SendEvent) => Promise<void>,
): Response {
  let ended!: () => void
  const running = new Promise<void>((resolve) => { ended = resolve })
  const body = eventStream(async (send) => {
    try {
      await run(send)
    } finally {
      caller.release()
      ended()
    }
  }, caller.hangUp)
  try {
    config.continueOnDisconnect?.(running)
  } catch (error) {
    caller.stop()
    void body.cancel()
    throw error
  }
  return new Response(body, { headers })
}

/** The OpenAI shapes of one answer, whole and in pieces. */
export function chatCompletion(id: string, model: string) {
  const base = { id, created: Math.floor(Date.now() / 1000), model }
  return {
    whole: (content: string, finishReason = 'stop'): Omit<ChatCompletion, 'usage'> => ({
      ...base,
      object: 'chat.completion',
      choices: [{ index: 0, message: { role: 'assistant', content }, finish_reason: finishReason }],
    }),
    chunk: (
      delta: ChatCompletionChunk['choices'][number]['delta'],
      finishReason: string | null = null,
    ): ChatCompletionChunk => ({
      ...base,
      object: 'chat.completion.chunk',
      choices: [{ index: 0, delta, finish_reason: finishReason }],
    }),
  }
}

export function completionUsage(usage: SandboxUsageReceipt): ChatCompletionUsage {
  return {
    prompt_tokens: usage.inputTokens,
    completion_tokens: usage.outputTokens,
    total_tokens: usage.inputTokens + usage.outputTokens,
  }
}
