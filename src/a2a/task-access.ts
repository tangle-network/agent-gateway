import type { Context } from 'hono'
import { errorText } from '../error-text'
import { a2aConfig, type A2AContext } from './context'
import { fail } from './jsonrpc'
import { readTaskOrigin } from './task-submission-recovery'
import { A2A_ERROR_CODES, type JSONRPCRequest, type Task } from './types'

/** The stored task a request names, once its caller is allowed to touch it. */
export async function loadTask(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  taskId: string,
): Promise<Task | Response> {
  const task = await ctx.taskStore.get(taskId)
  if (!task) return c.json(fail(req.id, A2A_ERROR_CODES.TASK_NOT_FOUND, `task '${taskId}' not found`))
  return await refuseTaskAccess(c, req, task, ctx) ?? task
}

async function refuseTaskAccess(
  c: Context,
  req: JSONRPCRequest,
  task: Task,
  ctx: A2AContext,
): Promise<Response | undefined> {
  const denied = (message: string) => c.json(fail(req.id, A2A_ERROR_CODES.TASK_ACCESS_DENIED, message), 403)
  const { config } = ctx
  const agentSlug = c.req.param('slug') ?? ''
  const origin = readTaskOrigin(task)
  if (origin) {
    const requestedAgent = await config.resolveAgent(agentSlug)
    if (!requestedAgent || requestedAgent.id !== origin.agentId) return denied('task belongs to a different agent')
  } else if (!config.x402.demoMode) {
    return denied('task origin is not recorded')
  }
  const authorize = a2aConfig(config)?.authorizeTaskAccess
  if (!authorize) {
    return config.x402.demoMode ? undefined : denied('task access authorization is not configured')
  }
  let allowed = false
  try {
    allowed = await authorize(task, {
      method: req.method,
      agentSlug,
      authorization: c.req.header('Authorization') ?? '',
      paymentSignature: c.req.header('X-Payment-Signature') ?? '',
    })
  } catch (error) {
    console.error(`[a2a] task access authorization failed for ${task.id}:`, errorText(error))
  }
  return allowed ? undefined : denied('task access denied')
}
