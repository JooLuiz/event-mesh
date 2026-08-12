import type {
  DeliveryScheduler,
  DeliverySchedulerConfig,
  EventMeshCallback,
  PendingDeliveryMessage,
} from "../../typings/meshTypes.js";
import type { EventMeshMessage } from "../../../typing/types.js";
import { PendingMessageQueue } from "../pendingMessageQueue.js";
import {
  DEFAULT_MAX_ITERATIONS_PER_TICK,
  DEFAULT_LOCAL_QUEUE_MAX_SIZE,
  DEFAULT_QUEUE_OVERFLOW_POLICY,
  SUBSCRIBER_CALLBACK_ERROR,
} from "../../constants/mesh.constants.js";

class SequentialDeliveryScheduler implements DeliveryScheduler {
  private readonly deliveryQueue: PendingMessageQueue<PendingDeliveryMessage>;
  private readonly maxIterationsPerTick: number;
  private pendingYieldTimeout: ReturnType<typeof setTimeout> | null = null;
  private isDraining = false;

  constructor(schedulerConfig?: DeliverySchedulerConfig) {
    this.maxIterationsPerTick =
      schedulerConfig?.maxIterationsPerTick ?? DEFAULT_MAX_ITERATIONS_PER_TICK;

    this.deliveryQueue = new PendingMessageQueue<PendingDeliveryMessage>({
      maxSize:
        schedulerConfig?.localQueueMaxSize ?? DEFAULT_LOCAL_QUEUE_MAX_SIZE,
      overflowPolicy:
        schedulerConfig?.localQueueOverflowPolicy ??
        DEFAULT_QUEUE_OVERFLOW_POLICY,
      onDropped: (droppedDelivery) => {
        schedulerConfig?.onLocalMessageDropped?.(droppedDelivery.message);
      },
    });
  }

  private hasPendingDeliveries = (): boolean => this.deliveryQueue.size > 0;

  private dequeueNextDelivery = (): PendingDeliveryMessage | undefined =>
    this.deliveryQueue.dequeue();

  private yieldToEventLoop = (): void => {
    this.isDraining = false;
    this.pendingYieldTimeout = setTimeout(() => {
      this.pendingYieldTimeout = null;
      if (this.hasPendingDeliveries()) this.requestDrain();
    }, 0);
  };

  private invokeCallbacks = (delivery: PendingDeliveryMessage): void => {
    delivery.callbacks.forEach((subscriberCallback: EventMeshCallback) => {
      try {
        subscriberCallback(delivery.message);
      } catch (callbackError) {
        console.error(SUBSCRIBER_CALLBACK_ERROR, callbackError);
      }
    });
  };

  private drainQueue = (): void => {
    let deliveriesProcessedInThisTick = 0;
    while (this.hasPendingDeliveries()) {
      if (deliveriesProcessedInThisTick >= this.maxIterationsPerTick) {
        this.yieldToEventLoop();
        return;
      }

      const nextDelivery = this.dequeueNextDelivery();
      if (!nextDelivery) continue;

      this.invokeCallbacks(nextDelivery);
      deliveriesProcessedInThisTick += 1;
    }

    this.isDraining = false;
  };

  private requestDrain = (): void => {
    if (this.isDraining) return;
    this.isDraining = true;
    queueMicrotask(this.drainQueue);
  };

  public scheduleDelivery = (
    message: EventMeshMessage,
    matchingCallbacks: Set<EventMeshCallback>,
  ): void => {
    if (matchingCallbacks.size === 0) return;
    const wasEnqueued = this.deliveryQueue.enqueue({
      message,
      callbacks: matchingCallbacks,
    });
    if (wasEnqueued) this.requestDrain();
  };

  public clear = () => {
    if (this.pendingYieldTimeout !== null) {
      clearTimeout(this.pendingYieldTimeout);
      this.pendingYieldTimeout = null;
    }

    this.deliveryQueue.clear();
  };
}

export { SequentialDeliveryScheduler };
