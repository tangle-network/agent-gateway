export class TaskCancellationRegistry {
  private readonly controllers = new Map<string, AbortController>()

  register(taskId: string): AbortSignal {
    const controller = new AbortController()
    this.controllers.set(taskId, controller)
    return controller.signal
  }

  clear(taskId: string): void {
    this.controllers.delete(taskId)
  }

  has(taskId: string): boolean {
    return this.controllers.has(taskId)
  }

  cancel(taskId: string): boolean {
    this.controllers.get(taskId)?.abort()
    return this.controllers.delete(taskId)
  }
}
