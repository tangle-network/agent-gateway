import { DatabaseSync } from 'node:sqlite'
import { Hono } from 'hono'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'

import {
  GatewayRefusal, SqlApiKeyStore, SqlGatewayUsageStore, createApiKeyRequestClaim, createApiKeyUsageSettlement, createHostGateway, mintApiKey,
  verifyApiKeyFromStore, type HostAgent, type HostGatewayConfig, type HostTurnRequest,
} from '../src/index'
import type { SqlAdapter } from '../src/a2a/task-store-sql'

/** A chat product with its own saved conversations, the real key and usage stores, and one SQLite database. */
let db: DatabaseSync
let app: Hono
/** The same product, where an answer costs money and the key has a cap. `heard` is what each hook was told. */
let paid: Hono
let store: SqlApiKeyStore
let heard: { limits: (number | undefined)[]; threads: (string | undefined)[] }
let keys: { owner: string; other: string; capped: string }
const agents: HostAgent[] = [
  { id: 'agent-1', ownerId: 'ada', slug: 'ada.machinist', description: { name: 'Machinist' } },
  { id: 'agent-2', ownerId: 'ada', slug: 'ada.private' },
  { id: 'agent-3', ownerId: 'ada', slug: 'ada.sold', pricePerTokenUsd: 0.01 },
]

beforeEach(async () => {
  db = new DatabaseSync(':memory:')
  db.exec('CREATE TABLE message(thread TEXT, turn TEXT, role TEXT, content TEXT)')
  const sql: SqlAdapter = {
    async exec(text, params = []) { return { rowsAffected: Number(db.prepare(text).run(...params as never[]).changes) } },
    async query<T>(text: string, params: readonly unknown[] = []) { return db.prepare(text).all(...params as never[]) as T[] },
  }
  store = new SqlApiKeyStore(sql)
  const usage = new SqlGatewayUsageStore(sql)
  await store.migrate()
  await usage.migrate()
  const issue = async (owner: string, rateLimit: number, spendingLimitCents: number | null = null) => {
    const key = await mintApiKey()
    await store.create(owner, { name: owner, keyHash: key.hash, keyPrefix: key.prefix, scopes: ['chat'], rateLimit,
      dailyLimit: 100, spendingLimitCents, expiresAt: new Date(Date.now() + 86_400_000) })
    return key.raw
  }
  keys = { owner: await issue('ada', 20), other: await issue('bob', 2), capped: await issue('ada', 60, 100) }
  heard = { limits: [], threads: [] }

  async function openTurn(request: HostTurnRequest) {
    heard.limits.push(request.maxOutputTokens)
    if (request.message === 'spend') throw new GatewayRefusal(422, 'no_credit', 'Add credit first.')
    const say = (role: string, content: string, thread: string) =>
      db.prepare('INSERT INTO message VALUES (?,?,?,?)').run(thread, request.turnId, role, content)
    const kept = db.prepare("SELECT thread, content FROM message WHERE turn=? AND role='assistant'").get(request.turnId) as { thread: string; content: string } | undefined
    const threadId = kept?.thread ?? request.threadId ?? crypto.randomUUID()
    if (!kept) say('user', request.message, threadId)
    const { n } = db.prepare("SELECT count(*) n FROM message WHERE thread=? AND role='user'").get(threadId) as { n: number }
    const reply = kept?.content ?? `${request.agent.slug} heard “${request.message}” (${n}, after ${request.history.length}).`
    return {
      threadId, ...(request.message === 'unsaid' ? {} : { replayed: !!kept }), url: 'https://chat.example/c/' + threadId, headers: { 'X-Agent-Version': 'v-7' },
      async *events() {
        if (request.message === 'break') { yield { type: 'text' as const, delta: 'half' }; throw new Error('/srv/secret/path failed') }
        yield { type: 'text' as const, delta: reply.slice(0, 5) }
        yield { type: 'text' as const, delta: reply.slice(5) }
        if (!kept) say('assistant', reply, threadId)
        yield { type: 'finish' as const, fields: { served: { model: 'm-1', harness: 'h-1' } },
          ...(request.message === 'count' ? { usage: { inputTokens: 7, outputTokens: 3, toolCallCount: 0, providerCostUsd: 0, budgetEnforced: true } } : {}) }
      },
    }
  }
  const config = {
    resolveAgent: async (slug, key) => {
      const agent = agents.find((candidate) => candidate.slug === slug)
      return agent && (key?.ownerId === agent.ownerId || slug === 'ada.machinist') ? agent : null
    },
    listAgents: async (key) => agents.filter((agent) => agent.ownerId === key.ownerId),
    authorizeConsumer: async (agent, caller) => caller.ownerId === agent.ownerId
      ? { allow: true } : { allow: false, reason: 'Ask its owner for access.', code: 'not_invited' },
    openTurn: async (request) => { const turn = await openTurn(request); return { ...turn, events: turn.events() } },
    verifyApiKey: (header) => verifyApiKeyFromStore(header, store),
    claimApiKeyRequest: createApiKeyRequestClaim(store),
    recordUsage: usage.recordUsage,
  } satisfies HostGatewayConfig
  app = new Hono().route('/v1', createHostGateway(config))
  paid = new Hono().route('/v1', createHostGateway({ ...config,
    authorizeConsumer: async (agent, caller) => { heard.threads.push(caller.threadId); return config.authorizeConsumer(agent, caller) },
    inputTokenBound: ({ threadId }) => { heard.threads.push(threadId); return 40 },
    apiKeyReservationLifecycle: store.reservations, settlePayment: createApiKeyUsageSettlement(store),
    maxOutputTokens: 20, defaultOutputTokens: 5,
  }))
})
afterEach(() => db.close())

const post = (path: string, body: unknown, headers: Record<string, string> = {}, key: string | null = keys.owner) =>
  app.request(path, { method: 'POST', body: typeof body === 'string' ? body : JSON.stringify(body),
    headers: { 'Content-Type': 'application/json', ...(key ? { Authorization: 'Bearer ' + key } : {}), ...headers } })
const says = (content: unknown) => ({ messages: [{ role: 'user', content }] })
const address = '/v1/agents/ada.machinist/chat/completions'

describe('a gateway for agents whose host runs the turns', () => {
  it('answers whole, answers a turn once, continues a conversation and streams the same words', async () => {
    const turn = crypto.randomUUID()
    const first = await post(address, says([{ type: 'text', text: 'Привет, Ωmega' }]), { 'Idempotency-Key': turn })
    expect(first.status).toBe(200)
    const body = await first.json() as Record<string, any>
    expect(body).toMatchObject({ id: 'chatcmpl-' + turn, model: 'ada.machinist', turn_id: turn, served: { model: 'm-1' } })
    expect(body.choices[0]).toEqual({ index: 0, finish_reason: 'stop', message: { role: 'assistant', content: 'ada.machinist heard “Привет, Ωmega” (1, after 0).' } })
    expect(body).not.toHaveProperty('usage')
    expect(Object.fromEntries(first.headers)).toMatchObject({ 'x-tangle-turn-id': turn, 'x-tangle-thread-id': body.thread_id, 'x-agent-version': 'v-7', location: body.url })

    const again = await (await post(address, says('Привет, Ωmega'), { 'Idempotency-Key': turn })).json() as Record<string, any>
    expect(again.choices[0].message).toEqual(body.choices[0].message)
    expect(again.thread_id).toBe(body.thread_id)

    const streamed = await post('/v1/chat/completions', { model: 'ada.machinist', stream: true, stream_options: { include_usage: true },
      messages: [{ role: 'user', content: 'before' }, { role: 'assistant', content: 'yes' }, { role: 'user', content: 'count' }] },
    { 'X-Tangle-Thread-Id': body.thread_id })
    expect(streamed.headers.get('content-type')).toContain('text/event-stream')
    const lines = (await streamed.text()).split('\n\n').filter((line) => line.startsWith('data: ')).map((line) => line.slice(6))
    expect(lines.pop()).toBe('[DONE]')
    const chunks = lines.map((line) => JSON.parse(line))
    expect(chunks.map((chunk) => chunk.choices[0]?.delta.content ?? '').join('')).toBe('ada.machinist heard “count” (2, after 2).')
    expect(chunks.at(-2)).toMatchObject({ choices: [{ finish_reason: 'stop' }], thread_id: body.thread_id, served: { harness: 'h-1' } })
    expect(chunks.at(-1).usage).toEqual({ prompt_tokens: 7, completion_tokens: 3, total_tokens: 10 })
  })

  it('tells nobody but its own key that an agent exists, and keeps limits and access', async () => {
    const hidden = '/v1/agents/ada.private/chat/completions', none = '/v1/agents/ada.nobody/chat/completions'
    expect((await post(hidden, says('hello'))).status).toBe(200)
    const [a, b] = [await post(hidden, says('hello'), {}, keys.other), await post(none, says('hello'), {}, keys.other)]
    expect([a.status, await a.json()]).toEqual([b.status, await b.json()])
    expect(a.status).toBe(404)
    for (const path of [hidden, none, address]) expect((await post(path, says('hello'), {}, null)).status).toBe(401)
    expect((await app.request(hidden)).status).toBe(404)
    expect(await (await app.request(address)).json()).toMatchObject({ slug: 'ada.machinist', name: 'Machinist', openai_compatible: true, payment_methods: [{ type: 'api_key' }] })
    const foreign = await app.request('/v1/agents/ada.machinist', { headers: { Authorization: 'Bearer not-a-key' } })
    expect([foreign.status, (await foreign.json() as any).slug]).toEqual([200, 'ada.machinist'])

    const denied = await post(address, says('hello'), {}, keys.other)
    expect([denied.status, (await denied.json() as any).error.code]).toEqual([403, 'not_invited'])
    const list = async (key: string) => ((await (await app.request('/v1/models', { headers: { Authorization: 'Bearer ' + key } })).json()) as any).data.map((item: any) => item.id)
    expect(await list(keys.owner)).toEqual(['ada.machinist', 'ada.private', 'ada.sold'])
    expect(await list(keys.other)).toEqual([])
    expect(await (await app.request('/v1/models/ada.machinist', { headers: { Authorization: 'Bearer ' + keys.other } })).json()).toMatchObject({ owned_by: 'ada.machinist' })
    const codes = []
    for (let i = 0; i < 20; i++) codes.push((await post(address, says('hello'))).status)
    expect(codes.at(-1)).toBe(429)
  })

  it('charges one turn once, holds nothing for a refusal, and gives the host the limit and conversation it was paid for', async () => {
    const sold = '/v1/agents/ada.sold/chat/completions', turn = crypto.randomUUID()
    const ask = (content: string, more = {}, headers: Record<string, string> = {}) => paid.request(sold, { method: 'POST', body: JSON.stringify({ ...says(content), ...more }),
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + keys.capped, ...headers } })
    const money = async () => {
      const key = (await store.list('ada')).find((item) => item.spendingLimitCents !== null)!
      const { held } = db.prepare(`SELECT coalesce(sum(r.reserved_cents), 0) AS held FROM agent_api_key_reservation r
        WHERE r.state <> 'released' AND NOT EXISTS (SELECT 1 FROM agent_api_key_usage u WHERE u.request_id = r.request_id)`).get() as { held: number }
      const { used } = db.prepare('SELECT count(*) AS used FROM agent_gateway_usage').get() as { used: number }
      return { spent: key.spentCents, held, used }
    }
    // 10 tokens at a cent each. The key has a dollar, and each request holds 45 to 60 cents of it, so a hold that stays refuses the third.
    const first = await ask('count', { max_tokens: 500 }, { 'Idempotency-Key': turn })
    expect(first.status).toBe(200)
    expect(await money()).toEqual({ spent: 10, held: 0, used: 1 })
    const whole = await first.json() as Record<string, any>
    for (const more of [{}, { stream: true }, {}]) {
      const again = await ask('count', more, { 'Idempotency-Key': turn })
      expect(again.status).toBe(200)
      expect(await again.text()).toContain(more && 'stream' in more ? '[DONE]' : whole.choices[0].message.content)
    }
    expect(await money()).toEqual({ spent: 10, held: 0, used: 1 })
    for (let i = 0; i < 4; i++) expect((await ask('spend', { stream: i % 2 === 0 })).status).toBe(422)
    expect(await money()).toEqual({ spent: 10, held: 0, used: 1 })

    // The largest limit the payment covers, or the default one, and never more.
    expect([heard.limits[0], heard.limits[1]]).toEqual([20, 5])
    heard.threads.length = 0
    await ask('count', {}, { 'X-Tangle-Thread-Id': whole.thread_id })
    expect(heard.threads).toEqual([whole.thread_id, whole.thread_id])
    expect(await money()).toEqual({ spent: 20, held: 0, used: 2 })
    // A host that sells must say whether the turn is new. Until it does, the hold stays and nothing is charged.
    expect((await ask('unsaid')).status).toBe(500)
    expect(await money()).toEqual({ spent: 20, held: 45, used: 2 })
    // Nothing costs anything at the free address, so a host is told no limit that the client did not set.
    await post(address, says('hello'))
    expect(heard.limits.at(-1)).toBeUndefined()
  })

  it('refuses what it cannot do by name, and gives the host’s own words for its refusals', async () => {
    const refused = async (body: unknown, headers?: Record<string, string>) => {
      const response = await post(address, body, headers)
      return [response.status, (await response.json() as any).error.code]
    }
    expect(await refused(says([{ type: 'image_url', image_url: { url: 'x' } }]))).toEqual([400, 'unsupported_request'])
    expect(await refused({ ...says('hello'), tools: [{ type: 'function' }] })).toEqual([400, 'unsupported_request'])
    expect(await refused({ messages: [{ role: 'assistant', content: 'hello' }] })).toEqual([400, 'unsupported_request'])
    expect(await refused('{')).toEqual([400, 'invalid_json'])
    expect(await refused(says('я'.repeat(70_000)))).toEqual([413, 'body_too_large'])
    expect(await refused(says('hello'), { 'Content-Type': 'text/plain' })).toEqual([415, 'invalid_content_type'])
    expect(await refused(says('spend'))).toEqual([422, 'no_credit'])
    expect(await refused({ ...says('spend'), stream: true })).toEqual([422, 'no_credit'])
    expect((await app.request('/v1/models', { method: 'DELETE' })).status).toBe(405)

    const whole = await (await post(address, says('break'))).text()
    const broken = await (await post(address, { ...says('break'), stream: true })).text()
    for (const text of [whole, broken]) {
      expect(text).toContain('agent_error')
      expect(text).not.toContain('secret')
    }
    expect(broken).not.toContain('[DONE]')
  })
})
