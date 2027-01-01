import type { Task } from './types'

const PAYMENT_RECOVERY_KEYS = [
  'gatewayFinalizing',
  'gatewayPaymentRelease',
  'gatewayPaymentRecovery',
] as const

const TASK_LEASE_MS = 5 * 60 * 1000

export interface TaskLease {
  id: string
  expiresAt: number
}

/** Ownership of one step of a task, until a worker that died can be replaced. */
export function newTaskLease(id = cryptoRandomId(), now = Date.now()): TaskLease {
  return { id, expiresAt: now + TASK_LEASE_MS }
}

export function isTaskLease(value: unknown): value is TaskLease {
  const lease = value as Partial<TaskLease> | null | undefined
  return isText(lease?.id) && Number.isFinite(lease?.expiresAt)
}

export function isText(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0
}

export function cryptoRandomId(): string {
  return crypto.randomUUID().replace(/-/g, '')
}

export function hasPendingPaymentRecovery(task: Task): boolean {
  return PAYMENT_RECOVERY_KEYS.some((key) => task.metadata?.[key] !== undefined)
}

export function withTaskMetadata(task: Task, key: string, value: unknown): Task {
  return { ...task, metadata: { ...task.metadata, [key]: value } }
}

export function clearTaskMetadata(task: Task, key: string): Task {
  if (!task.metadata || !(key in task.metadata)) return task
  const { [key]: _cleared, ...metadata } = task.metadata
  if (Object.keys(metadata).length > 0) return { ...task, metadata }
  const { metadata: _metadata, ...withoutMetadata } = task
  return withoutMetadata
}
