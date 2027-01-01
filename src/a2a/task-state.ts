import type { Task, TaskStatus, Message } from './types'
import { clearTaskExecution } from './execution-fence'
import { errorText } from '../error-text'
import { hasPendingPaymentRecovery, newTaskLease, withTaskMetadata, type TaskLease } from './task-metadata'

export interface TaskStateStore {
  get(id: string): Promise<Task | undefined>
  compareAndSet?(expected: Task, next: Task): Promise<boolean>
}

export const TERMINAL_STATES: ReadonlySet<Task['status']['state']> = new Set([
  'completed',
  'canceled',
  'failed',
  'rejected',
])

export function isTerminal(state: Task['status']['state']): boolean {
  return TERMINAL_STATES.has(state)
}

export function shouldPreserveTask(task: Task): boolean {
  return isTerminal(task.status.state) || hasPendingPaymentRecovery(task)
}

export async function compareAndSetTask(
  taskStore: TaskStateStore,
  expected: Task,
  next: Task,
): Promise<boolean> {
  if (!taskStore.compareAndSet) {
    throw new Error('A2A task store does not provide compareAndSet')
  }
  return taskStore.compareAndSet(expected, next)
}

export async function persistTaskIfCurrent(
  taskStore: TaskStateStore,
  expected: Task,
  next: Task,
): Promise<Task> {
  if (expected === next || JSON.stringify(expected) === JSON.stringify(next)) return expected
  if (await compareAndSetTask(taskStore, expected, next)) return next
  return await taskStore.get(expected.id) ?? expected
}

/** End a task that lost its owner, say why on the task, and tell its webhooks. */
export async function failTask(
  deps: { taskStore: TaskStateStore; deliverPush?: (task: Task) => Promise<void> },
  expected: Task,
  clean: Task,
  reasonKey: string,
  reason: Record<string, unknown>,
): Promise<Task> {
  const failed = withTaskMetadata(withStatus(clean, 'failed'), reasonKey, reason)
  if (!await compareAndSetTask(deps.taskStore, expected, failed)) {
    return await deps.taskStore.get(expected.id) ?? failed
  }
  await deps.deliverPush?.(failed)
  return failed
}

/** A step of a task that outlives its request, stored on the task under one metadata key. */
export interface RecoverableStep {
  lease: TaskLease
  recoveryAttempts?: number
  recoveryError?: string
}

/** Leave a failed step to the next worker: a fresh lease, one more attempt and the reason. */
export async function retainForRecovery(
  taskStore: TaskStateStore,
  taskId: string,
  leaseId: string,
  key: string,
  read: (task: Task) => RecoverableStep | undefined,
  error: unknown,
): Promise<Task | undefined> {
  const current = await taskStore.get(taskId)
  const step = current && read(current)
  if (!current || !step || step.lease.id !== leaseId) return undefined
  const next = withTaskMetadata(current, key, {
    ...step,
    lease: newTaskLease(),
    recoveryAttempts: (step.recoveryAttempts ?? 0) + 1,
    recoveryError: errorText(error),
  })
  return await compareAndSetTask(taskStore, current, next) ? next : taskStore.get(taskId)
}

export function withStatus(
  task: Task,
  state: TaskStatus['state'],
  message?: Message,
  artifacts?: Task['artifacts'],
): Task {
  const next: Task = {
    ...task,
    status: { state, timestamp: nowIso(), ...(message ? { message } : {}) },
    ...(artifacts !== undefined ? { artifacts } : {}),
  }
  return isSettled(state) ? clearTaskExecution(next) : next
}

export function agentMessage(task: Task, text: string): Message {
  return {
    kind: 'message',
    role: 'agent',
    parts: [{ kind: 'text', text }],
    messageId: `${task.id}-input-required-${stableMessageDigest(text)}`,
    taskId: task.id,
    contextId: task.contextId,
  }
}

/** Whether a task's status is the last one its caller gets for this message. */
export function isSettled(state: Task['status']['state']): boolean {
  return isTerminal(state) || state === 'input-required'
}

export function nowIso(): string {
  return new Date().toISOString()
}

function stableMessageDigest(value: string): string {
  let hash = 2166136261
  for (let index = 0; index < value.length; index += 1) {
    hash ^= value.charCodeAt(index)
    hash = Math.imul(hash, 16777619)
  }
  return (hash >>> 0).toString(16).padStart(8, '0')
}
