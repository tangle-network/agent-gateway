import type { Context } from 'hono'
import { errorText } from '../error-text'
import { a2aConfig, type A2AContext } from './context'
import { fail, ok } from './jsonrpc'
import {
  validatePushNotificationUrl,
  type PushNotificationStore,
  type TaskPushNotificationConfig,
} from './push-notifications'
import { loadTask } from './task-access'
import {
  A2A_ERROR_CODES,
  type JSONRPCRequest,
  type TaskIdParams,
  type TaskPushNotificationConfigGetParams,
} from './types'

/** Run one `tasks/pushNotificationConfig/*` method. */
export async function handlePushConfig(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  run: (c: Context, req: JSONRPCRequest, ctx: A2AContext, store: PushNotificationStore) => Promise<Response>,
): Promise<Response> {
  return ctx.pushStore
    ? run(c, req, ctx, ctx.pushStore)
    : c.json(fail(req.id, A2A_ERROR_CODES.PUSH_NOT_SUPPORTED, 'push notifications not configured'))
}

export async function setPushConfig(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  store: PushNotificationStore,
): Promise<Response> {
  const invalid = (message: string) => c.json(fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, message))
  const params = req.params as TaskPushNotificationConfig | undefined
  if (!params || typeof params.taskId !== 'string' || !params.pushNotificationConfig?.id) {
    return invalid('params.taskId and params.pushNotificationConfig.id required')
  }
  const { taskId, pushNotificationConfig } = params
  if (typeof pushNotificationConfig.url !== 'string') return invalid('pushNotificationConfig.url required')
  const task = await loadTask(c, req, ctx, taskId)
  if (task instanceof Response) return task
  const pushUrl = validatePushNotificationUrl(pushNotificationConfig.url)
  if (!pushUrl) return invalid('pushNotificationConfig.url is not a safe HTTPS destination')
  const urlValidator = a2aConfig(ctx.config)?.pushUrlValidator
  if (!ctx.config.x402.demoMode && !urlValidator) return invalid('production push URL validation is not configured')
  let allowedByHostPolicy = true
  try {
    if (urlValidator) allowedByHostPolicy = await urlValidator(pushUrl)
  } catch (error) {
    allowedByHostPolicy = false
    console.error(`[a2a] push URL policy failed for task ${task.id}:`, errorText(error))
  }
  if (!allowedByHostPolicy) return invalid('pushNotificationConfig.url was rejected')
  await store.set(taskId, pushNotificationConfig)
  const stored = await store.get(taskId, pushNotificationConfig.id)
  return c.json(ok(req.id, { taskId, pushNotificationConfig: stored }))
}

export async function getPushConfig(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  store: PushNotificationStore,
): Promise<Response> {
  const named = await namedPushConfig(c, req, ctx)
  if (named instanceof Response) return named
  const config = await store.get(named.taskId, named.configId)
  return c.json(config
    ? ok(req.id, { taskId: named.taskId, pushNotificationConfig: config })
    : fail(
        req.id,
        A2A_ERROR_CODES.TASK_NOT_FOUND,
        `push config '${named.configId}' not found for task '${named.taskId}'`,
      ))
}

export async function listPushConfigs(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  store: PushNotificationStore,
): Promise<Response> {
  const params = req.params as TaskIdParams | undefined
  if (typeof params?.id !== 'string') {
    return c.json(fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, 'params.id required'))
  }
  const task = await loadTask(c, req, ctx, params.id)
  if (task instanceof Response) return task
  const configs = await store.list(params.id)
  return c.json(ok(req.id, configs.map((config) => ({ taskId: params.id, pushNotificationConfig: config }))))
}

export async function deletePushConfig(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
  store: PushNotificationStore,
): Promise<Response> {
  const named = await namedPushConfig(c, req, ctx)
  if (named instanceof Response) return named
  await store.delete(named.taskId, named.configId)
  return c.json(ok(req.id, null))
}

async function namedPushConfig(
  c: Context,
  req: JSONRPCRequest,
  ctx: A2AContext,
): Promise<{ taskId: string; configId: string } | Response> {
  const params = req.params as TaskPushNotificationConfigGetParams | undefined
  if (!params || typeof params.id !== 'string' || typeof params.pushNotificationConfigId !== 'string') {
    return c.json(
      fail(req.id, A2A_ERROR_CODES.INVALID_PARAMS, 'params.id and params.pushNotificationConfigId required'),
    )
  }
  const task = await loadTask(c, req, ctx, params.id)
  return task instanceof Response ? task : { taskId: params.id, configId: params.pushNotificationConfigId }
}
