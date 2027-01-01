import type { GatewayState } from '../dispatch'
import type { GatewayConfig } from '../types'
import type { PushNotificationStore } from './push-notifications'
import type { TaskCancellationRegistry } from './task-cancellation'
import type { TaskStore } from './task-store'
import type { Task } from './types'

/** What every A2A method of one gateway works with. */
export interface A2AContext {
  config: GatewayConfig
  state: GatewayState
  taskStore: TaskStore
  pushStore?: PushNotificationStore
  cancels: TaskCancellationRegistry
  /** Tell a task's webhooks that it ended. Does nothing for a task that has not. */
  deliverPush: (task: Task) => Promise<void>
}

export function a2aConfig(config: GatewayConfig): Exclude<GatewayConfig['a2a'], false | undefined> | undefined {
  return config.a2a === false ? undefined : config.a2a
}
