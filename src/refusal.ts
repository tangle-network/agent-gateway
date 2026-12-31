/** A refusal the host words itself. Thrown from any host hook, it reaches the caller with this status and code. */
export class GatewayRefusal extends Error {
  readonly status: number
  readonly code: string
  readonly headers: Record<string, string>
  /** More fields of the answer, beside `error`. */
  readonly fields: Record<string, unknown>

  constructor(status: number, code: string, message: string, more: {
    headers?: Record<string, string>
    fields?: Record<string, unknown>
  } = {}) {
    super(message)
    this.name = 'GatewayRefusal'
    this.status = Number.isInteger(status) && status >= 400 && status <= 599 ? status : 500
    this.code = code
    this.headers = more.headers ?? {}
    this.fields = more.fields ?? {}
  }

  body(): Record<string, unknown> {
    const type = this.status === 401 ? 'authentication_error'
      : this.status === 429 ? 'rate_limit_error'
        : this.status >= 500 ? 'server_error' : 'invalid_request_error'
    return { error: { type, code: this.code, message: this.message }, ...this.fields }
  }
}
