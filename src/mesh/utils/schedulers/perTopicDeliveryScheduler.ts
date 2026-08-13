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

class PerTopicDeliveryScheduler implements DeliveryScheduler {
  private static readonly HEAD_COMPACTION_THRESHOLD = 1024;
  private readonly queuesByTopic: Map<
    string,
    PendingMessageQueue<PendingDeliveryMessage>
  > = new Map<string, PendingMessageQueue<PendingDeliveryMessage>>();
  /**
   * Round-robin cursor over active topics.
   *
   * Each iteration of the drain loop takes the first topic in this list,
   * processes EXACTLY ONE message from that topic's queue, and — if the
   * topic's queue is not empty afterwards — pushes the topic back to the
   * end of this list.
   *
   * This preserves FIFO ordering within a topic while interleaving
   * delivery ACROSS topics, so a high-frequency topic cannot starve
   * a low-frequency one. Conceptually the same model Kafka uses with
   * partitions.
   */
  private readonly topicRotationOrder: string[] = [];
  private readonly maxIterationsPerTick: number;
  private readonly schedulerDeliveryConfig: DeliverySchedulerConfig | undefined;
  private pendingYieldTimeout: ReturnType<typeof setTimeout> | null = null;
  private headIndexOfRotation = 0;
  private isDraining = false;

  constructor(schedulerConfig?: DeliverySchedulerConfig) {
    this.maxIterationsPerTick =
      schedulerConfig?.maxIterationsPerTick ?? DEFAULT_MAX_ITERATIONS_PER_TICK;
    this.schedulerDeliveryConfig = schedulerConfig;
  }

  private createTopicQueue = (schedulerConfig?: DeliverySchedulerConfig) => {
    return new PendingMessageQueue<PendingDeliveryMessage>({
      maxSize:
        schedulerConfig?.localQueueMaxSize ?? DEFAULT_LOCAL_QUEUE_MAX_SIZE,
      overflowPolicy:
        schedulerConfig?.localQueueOverflowPolicy ??
        DEFAULT_QUEUE_OVERFLOW_POLICY,
      onDropped: (droppedDelivery) => {
        schedulerConfig?.onLocalMessageDropped?.(droppedDelivery.message);
      },
    });
  };

  private dequeueNextTopicInRotation = (): string | undefined => {
    if (this.headIndexOfRotation >= this.topicRotationOrder.length) {
      return undefined;
    }
    const currentTopic = this.topicRotationOrder[this.headIndexOfRotation];
    this.headIndexOfRotation += 1;
    return currentTopic;
  };

  private dequeueNextDeliveryOfTopic = (
    topicQueue: PendingMessageQueue<PendingDeliveryMessage>,
  ): PendingDeliveryMessage | undefined => topicQueue.dequeue();

  private hasRemainingDeliveries = (
    topicQueue: PendingMessageQueue<PendingDeliveryMessage>,
  ): boolean => topicQueue.size > 0;

  private compactRotationIfNeeded = (): void => {
    const consumedIsLargeEnough =
      this.headIndexOfRotation >=
      PerTopicDeliveryScheduler.HEAD_COMPACTION_THRESHOLD;
    const consumedIsAtLeastHalfOfArray =
      this.headIndexOfRotation * 2 >= this.topicRotationOrder.length;

    if (consumedIsLargeEnough && consumedIsAtLeastHalfOfArray) {
      this.topicRotationOrder.splice(0, this.headIndexOfRotation);
      this.headIndexOfRotation = 0;
    }
  };

  private yieldToEventLoop = (): void => {
    this.isDraining = false;
    this.pendingYieldTimeout = setTimeout(() => {
      this.pendingYieldTimeout = null;
      const stillHasWork =
        this.headIndexOfRotation < this.topicRotationOrder.length;
      if (stillHasWork) this.requestDrain();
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

  /**
   * Round-robin drain.
   *
   * For each iteration:
   *   1. Take the topic at the front of the rotation.
   *   2. Deliver ONE message from that topic's queue.
   *   3. If the topic still has queued deliveries, push it to the back
   *      of the rotation. Otherwise drop it from tracking entirely.
   *
   * A callback executed here may synchronously publish new messages
   * (re-entrance). Those are enqueued into the appropriate topic queue
   * and picked up by the same running drain — no re-scheduling needed.
   */
  private drainAllQueues = (): void => {
    let deliveriesProcessedInThisTick = 0;
    while (this.headIndexOfRotation < this.topicRotationOrder.length) {
      if (deliveriesProcessedInThisTick >= this.maxIterationsPerTick) {
        this.yieldToEventLoop();
        return;
      }

      const currentTopic = this.dequeueNextTopicInRotation();
      if (!currentTopic) continue;

      const topicQueueState = this.queuesByTopic.get(currentTopic);
      if (!topicQueueState || !this.hasRemainingDeliveries(topicQueueState)) {
        this.queuesByTopic.delete(currentTopic);
        continue;
      }

      const nextDelivery = this.dequeueNextDeliveryOfTopic(topicQueueState);
      if (nextDelivery) this.invokeCallbacks(nextDelivery);
      if (this.hasRemainingDeliveries(topicQueueState)) {
        this.topicRotationOrder.push(currentTopic);
      } else {
        this.queuesByTopic.delete(currentTopic);
      }

      this.compactRotationIfNeeded();
      deliveriesProcessedInThisTick += 1;
    }

    this.topicRotationOrder.length = 0;
    this.headIndexOfRotation = 0;
    this.isDraining = false;
  };

  private requestDrain = (): void => {
    if (this.isDraining) return;
    this.isDraining = true;
    queueMicrotask(this.drainAllQueues);
  };

  /**
   * Enqueues one delivery for a topic.
   *
   * If the topic is new (no active queue yet), it is registered in
   * `topicRotationOrder` here. If the topic already has an active queue,
   * we do NOT push it to rotation again — the drain loop is responsible
   * for re-adding it at the end of the current iteration when the queue
   * still has pending deliveries. This split avoids duplicate rotation
   * entries when a callback re-publishes to the same topic mid-drain.
   */
  public scheduleDelivery = (
    message: EventMeshMessage,
    matchingCallbacks: Set<EventMeshCallback>,
  ): void => {
    if (matchingCallbacks.size === 0) return;

    const publishedTopic = message.topic;

    const topicAlreadyKnown = this.queuesByTopic.has(publishedTopic);
    const topicQueue =
      this.queuesByTopic.get(publishedTopic) ??
      this.createTopicQueue(this.schedulerDeliveryConfig);

    if (!topicAlreadyKnown) {
      this.queuesByTopic.set(publishedTopic, topicQueue);
    }

    const wasEnqueued = topicQueue.enqueue({
      message,
      callbacks: matchingCallbacks,
    });

    if (!wasEnqueued) {
      if (!topicAlreadyKnown && topicQueue.size === 0) {
        this.queuesByTopic.delete(publishedTopic);
      }
      return;
    }
    if (!topicAlreadyKnown) {
      this.topicRotationOrder.push(publishedTopic);
    }

    this.requestDrain();
  };

  public clear = () => {
    if (this.pendingYieldTimeout !== null) {
      clearTimeout(this.pendingYieldTimeout);
      this.pendingYieldTimeout = null;
    }

    this.queuesByTopic.clear();
    this.topicRotationOrder.length = 0;
    this.headIndexOfRotation = 0;
  };
}

export { PerTopicDeliveryScheduler };
