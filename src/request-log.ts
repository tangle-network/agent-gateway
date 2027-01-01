import type { AuthorizedRequest } from './dispatch-types'
import { errorText } from './error-text'
import type { RequestContext } from './observer'

export function requestContext(authz: AuthorizedRequest): RequestContext {
  return { requestId: authz.requestId, agentSlug: authz.agent.slug, startMs: authz.startMs }
}

/** Wait for a release of money. One that fails is logged here and finished by payment recovery. */
export async function logReleaseFailure(authz: AuthorizedRequest, release: Promise<void>): Promise<void> {
  try {
    await release
  } catch (error) {
    console.error(`[agent-gateway] payment release failed for ${authz.requestId}:`, errorText(error))
  }
}
