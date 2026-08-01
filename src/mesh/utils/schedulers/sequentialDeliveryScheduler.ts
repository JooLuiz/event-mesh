import type { EventMeshCallback } from "../../typings/meshTypes.js";
import type {
  DeliveryScheduler,
  DeliverySchedulerConfig,
  EventMeshMessage,
  PendingDeliveryMessage,
} from "../../../typing/types.js";
import {
  DEFAULT_MAX_ITERATIONS_PER_TICK,
  SUBSCRIBER_CALLBACK_ERROR,
} from "../../../utils/constants.js";

class SequentialDeliveryScheduler implements DeliveryScheduler {
  private static readonly HEAD_COMPACTION_THRESHOLD = 1024;
  private readonly deliveryQueue: PendingDeliveryMessage[] = [];
  private readonly maxIterationsPerTick: number;
  private pendingYieldTimeout: ReturnType<typeof setTimeout> | null = null;
  private headIndex = 0;
  private isDraining = false;

  constructor(schedulerConfig?: DeliverySchedulerConfig) {
    this.maxIterationsPerTick =
      schedulerConfig?.maxIterationsPerTick ?? DEFAULT_MAX_ITERATIONS_PER_TICK;
  }

  private hasPendingDeliveries = (): boolean =>
    this.headIndex < this.deliveryQueue.length;

  private dequeueNextDelivery = (): PendingDeliveryMessage | undefined => {
    if (!this.hasPendingDeliveries()) return undefined;
    const nextDelivery = this.deliveryQueue[this.headIndex];
    this.headIndex += 1;
    return nextDelivery;
  };

  private compactConsumedPrefixIfNeeded = (): void => {
    const consumedIsLargeEnough =
      this.headIndex >= SequentialDeliveryScheduler.HEAD_COMPACTION_THRESHOLD;
    const consumedIsAtLeastHalfOfArray =
      this.headIndex * 2 >= this.deliveryQueue.length;
    if (consumedIsLargeEnough && consumedIsAtLeastHalfOfArray) {
      this.deliveryQueue.splice(0, this.headIndex);
      this.headIndex = 0;
    }
  };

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
      this.compactConsumedPrefixIfNeeded();
      deliveriesProcessedInThisTick += 1;
    }

    this.deliveryQueue.length = 0;
    this.headIndex = 0;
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
    this.deliveryQueue.push({ message, callbacks: matchingCallbacks });
    this.requestDrain();
  };

  public clear = () => {
    if (this.pendingYieldTimeout !== null) {
      clearTimeout(this.pendingYieldTimeout);
      this.pendingYieldTimeout = null;
    }

    this.deliveryQueue.length = 0;
    this.headIndex = 0;
  };
}

export { SequentialDeliveryScheduler };
