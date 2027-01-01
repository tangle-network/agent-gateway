import {
  clearTaskMetadata,
  isTaskLease,
  isText,
  newTaskLease,
  type TaskLease,
} from './task-metadata'
import type { Task } from './types'
import { failTask, persistTaskIfCurrent, type TaskStateStore } from './task-state'

const TASK_ORIGIN_METADATA_KEY = 'gatewayOrigin'
const TASK_SUBMISSION_METADATA_KEY = 'gatewaySubmission'
const TASK_SUBMISSION_RECOVERY_METADATA_KEY = 'gatewaySubmissionRecovery'

export interface TaskOriginAgent {
  id: string
  slug: string
}

export interface TaskSubmissionIdentity {
  agent: TaskOriginAgent
  requestId: string
  consumerId: string
}

interface TaskOriginBinding {
  version: 1
  agentId: string
  agentSlug: string
}

export interface TaskSubmissionRecord {
  version: 1
  lease: TaskLease
  agentId: string
  agentSlug: string
  requestId: string
  consumerId: string
}

export interface SubmissionRecoveryDependencies {
  taskStore: TaskStateStore
  deliverPush: (task: Task) => Promise<void>
}

export function withTaskOrigin(
  metadata: Record<string, unknown> | undefined,
  agent: TaskOriginAgent,
): Record<string, unknown> {
  return {
    ...(metadata ?? {}),
    [TASK_ORIGIN_METADATA_KEY]: {
      version: 1,
      agentId: agent.id,
      agentSlug: agent.slug,
    } satisfies TaskOriginBinding,
  }
}

export function withTaskSubmission(
  metadata: Record<string, unknown> | undefined,
  identity: TaskSubmissionIdentity,
): Record<string, unknown> {
  const origin = metadata?.[TASK_ORIGIN_METADATA_KEY]
  return {
    ...(origin === undefined ? withTaskOrigin(metadata, identity.agent) : metadata),
    [TASK_SUBMISSION_METADATA_KEY]: {
      version: 1,
      lease: newTaskLease(),
      agentId: identity.agent.id,
      agentSlug: identity.agent.slug,
      requestId: identity.requestId,
      consumerId: identity.consumerId,
    } satisfies TaskSubmissionRecord,
  }
}

export function readTaskOrigin(task: Task): TaskOriginBinding | undefined {
  const raw = task.metadata?.[TASK_ORIGIN_METADATA_KEY]
  if (!raw || typeof raw !== 'object') return undefined
  const origin = raw as Partial<TaskOriginBinding>
  return origin.version === 1 && isText(origin.agentId) && isText(origin.agentSlug)
    ? origin as TaskOriginBinding
    : undefined
}

export function readTaskSubmission(task: Task): TaskSubmissionRecord | undefined {
  const raw = task.metadata?.[TASK_SUBMISSION_METADATA_KEY]
  if (!raw || typeof raw !== 'object') return undefined
  const submission = raw as Partial<TaskSubmissionRecord>
  return submission.version === 1 && isTaskLease(submission.lease) &&
    isText(submission.agentId) && isText(submission.agentSlug) && isText(submission.requestId) &&
    typeof submission.consumerId === 'string'
    ? submission as TaskSubmissionRecord
    : undefined
}

export function clearTaskSubmission(task: Task): Task {
  return clearTaskMetadata(task, TASK_SUBMISSION_METADATA_KEY)
}

export async function recoverSubmissionIfNeeded(
  task: Task,
  deps: SubmissionRecoveryDependencies,
): Promise<Task> {
  const raw = task.metadata?.[TASK_SUBMISSION_METADATA_KEY]
  if (raw === undefined) return task
  const submission = readTaskSubmission(task)
  if (submission && submission.lease.expiresAt > Date.now()) return task
  const cleanTask = clearTaskSubmission(task)
  if (task.status.state !== 'submitted') return persistTaskIfCurrent(deps.taskStore, task, cleanTask)
  return failTask(deps, task, cleanTask, TASK_SUBMISSION_RECOVERY_METADATA_KEY, {
    error: submission
      ? 'A2A task submission lease expired before payment authorization completed'
      : 'A2A task submission lease is invalid',
  })
}
