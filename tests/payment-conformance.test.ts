/** One contract for every way to pay, over every way to ask. Only the fixtures differ. */
import { describe, expect, it } from 'vitest'
import { createAgentGateway } from '../src/middleware'
import type { MppChargeOperation } from '../src/mpp-payment'
import { MemoryNonceStore } from '../src/nonce-store'
import { MemoryPaymentOperations } from '../src/payment-operations'
import { MemoryPaymentRecoveryStore } from '../src/payment-recovery'
import type { GatewayConfig } from '../src/types'
import { makeAgent, operatorAddress, StubSandbox, textMessage, verifyDemoApiKey } from './a2a-harness'
import { durableSandbox } from './detached-sandbox'

const commitment = `0x${'ab'.repeat(32)}`
const spend = (signature: string) => ({
  commitment,
  signature,
  operator: operatorAddress,
  amount: '1000000000',
  nonce: '7',
  expiry: String(Math.floor(Date.now() / 1000) + 600),
})
const credential = (method: string, payload: object) =>
  ({ Authorization: `Payment ${method} ${Buffer.from(JSON.stringify(payload)).toString('base64url')}` })

interface Provider {
  name: string
  pay: (valid: boolean) => Record<string, string>
  mpp?: 'blueprintevm' | 'stripe'
  /** Where a payment ends after an answer. An API key is billed from its usage and holds no payment. */
  paid?: 'settled' | 'confirmed'
}

const providers: Provider[] = [
  { name: 'API key', pay: (valid) => ({ Authorization: valid ? 'Bearer sk_agent_ok' : 'Bearer unknown' }) },
  {
    name: 'x402',
    pay: (valid) => ({ 'X-Payment-Signature': JSON.stringify(spend(valid ? '0xsig' : 'forged')) }),
    paid: 'settled',
  },
  {
    name: 'BlueprinTEVM MPP',
    mpp: 'blueprintevm',
    pay: (valid) => credential('blueprintevm', spend(valid ? '0xsig' : 'forged')),
    paid: 'settled',
  },
  {
    name: 'MPP charge',
    mpp: 'stripe',
    pay: (valid) => credential('stripe', { token: valid ? 'paid' : 'forged' }),
    paid: 'confirmed',
  },
]

const chat = (stream: boolean) => ({
  path: '/test-agent/chat/completions',
  body: { messages: [{ role: 'user', content: 'hi' }], stream },
})
const a2a = (method: string) => ({
  path: '/test-agent',
  body: { jsonrpc: '2.0', id: 1, method, params: { message: textMessage('hi') } },
})
const routes = [
  { route: 'chat', ...chat(false) },
  { route: 'streamed chat', ...chat(true) },
  { route: 'message/send', ...a2a('message/send') },
  { route: 'message/stream', ...a2a('message/stream') },
]

function fixture(provider: Provider, sandboxFails = false) {
  const seen = { runs: 0, usage: 0 }
  const charges = new Map<string, MppChargeOperation>()
  const operations = new MemoryPaymentOperations()
  const answer = new StubSandbox(['paid ', 'answer'])
  const box = durableSandbox({
    streamPrompt: () => {
      seen.runs += 1
      return answer.streamPrompt()
    },
  }, 'conformance-sandbox')
  const config: GatewayConfig = {
    authorizeConsumer: async () => ({ allow: true }),
    resolveAgent: async () => makeAgent(),
    getSandbox: async () => {
      if (sandboxFails) throw new Error('no sandbox')
      return box
    },
    recordUsage: async () => { seen.usage += 1 },
    verifyApiKey: verifyDemoApiKey,
    nonceStore: new MemoryNonceStore(),
    paymentRecovery: { store: new MemoryPaymentRecoveryStore() },
    x402: {
      operatorAddress,
      chainId: 1,
      demoMode: true,
      verifySigner: async ({ signature }) => signature === '0xsig',
      paymentProtocolVersion: 2,
      paymentOperations: operations,
    },
    ...(provider.mpp === 'blueprintevm' ? { mpp: { realm: 'test', method: 'blueprintevm' } } : {}),
    ...(provider.mpp === 'stripe' ? { mpp: {
      realm: 'test',
      method: 'stripe',
      authenticateCredential: async (payload) =>
        payload.token === 'paid' ? { consumerId: 'payer', paymentIdentity: 'pi_1' } : null,
      charge: {
        protocolVersion: 1,
        confirmPayment: async ({ operationId, requestId, method }) => {
          const operation: MppChargeOperation = {
            protocolVersion: 1, operationId, acquiredByRequestId: requestId, method, receipt: 'pi_1', state: 'confirmed',
          }
          charges.set(operationId, operation)
          return operation
        },
        releasePayment: async (operation) => {
          const released: MppChargeOperation = { ...operation, state: 'released' }
          charges.set(operation.operationId, released)
          return released
        },
        recoverPayment: async (operationId) => charges.get(operationId) ?? { operationId, state: 'not-found' },
      },
    } } : {}),
  }
  const app = createAgentGateway(config)
  const ask = async ({ path, body }: { path: string; body: object }, valid = true) => {
    const response = await app.request(path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...provider.pay(valid) },
      body: JSON.stringify(body),
    })
    return { status: response.status, text: await response.text() }
  }
  const payment = () => charges.values().next().value?.state ?? operations.get(`x402:${commitment}:7`)?.state
  return { ask, seen, payment }
}

describe.each(providers)('payment contract of $name', (provider) => {
  it.each(routes)('answers $route and bills it once, and never twice for one payment', async (request) => {
    const { ask, seen, payment } = fixture(provider)
    const first = await ask(request)
    expect(first.status).toBe(200)
    expect(first.text).toContain('answer')
    expect(seen).toEqual({ runs: 1, usage: 1 })
    expect(payment()).toBe(provider.paid)

    const second = await ask(request)
    const runs = provider.paid ? 1 : 2
    expect(second.text.includes('answer')).toBe(!provider.paid)
    expect(seen).toEqual({ runs, usage: runs })
  })

  it.each(routes)('refuses a bad credential on $route before any work', async (request) => {
    const { ask, seen, payment } = fixture(provider)
    expect((await ask(request, false)).status).toBe(provider.name === 'x402' ? 402 : 401)
    expect(seen).toEqual({ runs: 0, usage: 0 })
    expect(payment()).toBeUndefined()
  })

  it.each(routes)('gives the payment back on $route when the agent never starts', async (request) => {
    const { ask, seen, payment } = fixture(provider, true)
    expect((await ask(request)).text).not.toContain('answer')
    expect(seen).toEqual({ runs: 0, usage: 0 })
    expect(payment()).toBe(provider.paid && 'released')
  })
})
