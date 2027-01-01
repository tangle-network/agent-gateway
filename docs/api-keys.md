# API key permissions

> Part of the [agent-gateway](../README.md) reference. See the README for the quickstart.

## API key permissions

Use `createApiKeyRoutes` with the app's existing key store and browser-session authenticator.
The authenticator must reject operator keys for credential management.
Declare prerequisites when one permission requires another:

```ts
createApiKeyRoutes({
  store: apiKeyStore,
  getAuthUserId: getBrowserSessionUserId,
  validScopes: ['operator:read', 'operator:write', 'operator:run'],
  scopeDependencies: { 'operator:run': ['operator:read'] },
  requireExpiryForScopes: ['operator:read', 'operator:run'],
})
```

Missing prerequisites return HTTP 400 with `api_key.scope_dependency` before key creation.
The issuer never adds missing prerequisites automatically.
Existing default-scope behavior still applies when scopes are omitted or contain no configured values.
Dependencies must name configured scopes in a plain record.
Use a computed property (`['__proto__']`) if that literal scope needs prerequisites.
`requireExpiryForScopes` rejects missing or nonfuture expiry dates for any matching normalized scope before storage.
The expiry check uses whole seconds to match the bundled SQL store.
Other scopes retain the existing optional-expiry behavior.
Request-time authentication must still enforce all required permissions, expiry, revocation, and workspace access.

## One limit for a request and the work it starts

A key with a spending limit can hold money for several pieces of work at once.
The gateway holds the price of each request by itself when the app sets both `claimApiKeyRequest: createApiKeyRequestClaim(apiKeyStore)`, which takes the hold, and `apiKeyReservationLifecycle`, which begins and releases it.
Without the first, it refuses every request of a key with a limit.
For work that goes on after the answer, such as a run that the request proposed, the app takes a second hold on the same key:

```ts
const { reservations } = apiKeyStore                       // SqlApiKeyStore
const runId = `run:${run.id}`                              // one id per piece of work, never reused

if (!await reservations.reserve(keyId, runId, 800)) {      // the most it may cost, in cents
  throw new GatewayRefusal(402, 'spending_limit', 'This key cannot pay for the run: its limit is used up, or it has expired.')
}
await reservations.begin(keyId, runId)                     // just before the work starts
const costCents = await startRun(run, { maxCostCents: 800 })
await apiKeyStore.recordUsage(keyId, costCents, runId)     // what it really cost
```

`reserve` answers `false` when spent money, open holds and the new hold together would pass the limit, and when the key has expired or was deleted.
`recordUsage` replaces the hold with the real cost, so the rest is free for the next request.
Repeating it with the same id and cost charges once.

- The runner must enforce the maximum itself. `recordUsage` refuses a cost above the hold, and the hold then stays.
- Call `release(keyId, runId)` when the work never began. After `begin` a hold stays until its cost is recorded, because something may have run. Pass `true` as the third argument only when you know that nothing did.
- `begin` refuses a key that has expired or was deleted in the meantime.
