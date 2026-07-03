import type { EventMeshMessage } from "../../typing/types.js";
interface PendingMessageQueueOptions {
  maxSize: number;
  onDropped?: (droppedMessage: EventMeshMessage) => void;
}
class PendingMessageQueue {
  private readonly maxSize: number;
  private readonly onDropped?: (droppedMessage: EventMeshMessage) => void;
  private readonly buffer: EventMeshMessage[] = [];

  constructor(options: PendingMessageQueueOptions) {
    this.maxSize = Math.max(0, options.maxSize);
    this.onDropped = options.onDropped;
  }

  public enqueue = (message: EventMeshMessage): void => {
    if (this.maxSize === 0) {
      this.onDropped?.(message);
      return;
    }

    while (this.buffer.length >= this.maxSize) {
      const droppedMessage = this.buffer.shift();
      if (droppedMessage) this.onDropped?.(droppedMessage);
    }

    this.buffer.push(message);
  };

  public dequeue = (): EventMeshMessage | undefined => this.buffer.shift();

  public get size(): number {
    return this.buffer.length;
  }

  public clear = (): void => {
    this.buffer.length = 0;
  };
}

export { PendingMessageQueue };
export type { PendingMessageQueueOptions };
