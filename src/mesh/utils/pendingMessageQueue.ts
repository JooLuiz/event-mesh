import type { QueueOverflowPolicy } from "../typings/meshTypes.js";

interface PendingMessageQueueOptions<TQueueItem> {
  maxSize: number;
  overflowPolicy: QueueOverflowPolicy;
  onDropped?: (droppedMessage: TQueueItem) => void;
}
class PendingMessageQueue<TQueueItem> {
  // Static Props
  private static readonly HEAD_COMPACTION_THRESHOLD = 1024;

  // Readonly Props
  private readonly maxSize: number;
  private readonly overflowPolicy: QueueOverflowPolicy;
  private readonly onDropped?: (droppedMessage: TQueueItem) => void;
  private readonly buffer: TQueueItem[] = [];

  // Private Props
  private headIndex = 0;

  constructor(options: PendingMessageQueueOptions<TQueueItem>) {
    this.maxSize = Math.max(0, options.maxSize);
    this.overflowPolicy = options.overflowPolicy;
    this.onDropped = options.onDropped;
  }

  private compactConsumedPrefixIfNeeded = (): void => {
    const consumption = this.headIndex;
    const consumedIsLargeEnough =
      consumption >= PendingMessageQueue.HEAD_COMPACTION_THRESHOLD;
    const consumedIsAtLeastHalfOfArray = consumption * 2 >= this.buffer.length;
    if (consumedIsLargeEnough && consumedIsAtLeastHalfOfArray) {
      this.buffer.splice(0, consumption);
      this.headIndex = 0;
    }
  };

  public get size(): number {
    return this.buffer.length - this.headIndex;
  }

  public enqueue = (incomingItem: TQueueItem): boolean => {
    if (this.maxSize === 0) {
      this.onDropped?.(incomingItem);
      return false;
    }

    if (this.size < this.maxSize) {
      this.buffer.push(incomingItem);
      return true;
    }

    switch (this.overflowPolicy) {
      case "dropOldest":
        const oldestItem = this.dequeue();
        if (oldestItem !== undefined) {
          this.onDropped?.(oldestItem);
        }

        this.buffer.push(incomingItem);
        return true;
      case "replaceNewest":
        const newestItem = this.buffer.pop();
        if (newestItem !== undefined) {
          this.onDropped?.(newestItem);
        }

        this.buffer.push(incomingItem);
        return true;
      case "rejectIncoming":
      default:
        this.onDropped?.(incomingItem);
        return false;
    }
  };

  public dequeue = (): TQueueItem | undefined => {
    if (this.size === 0) return undefined;
    const queueItem = this.buffer[this.headIndex];
    this.headIndex += 1;
    this.compactConsumedPrefixIfNeeded();
    return queueItem;
  };

  public clear = (): void => {
    this.buffer.length = 0;
    this.headIndex = 0;
  };
}

export { PendingMessageQueue };
export type { PendingMessageQueueOptions };
