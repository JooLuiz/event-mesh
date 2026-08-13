import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { PerTopicDeliveryScheduler } from "../perTopicDeliveryScheduler.js";
import { SUBSCRIBER_CALLBACK_ERROR } from "../../../constants/mesh.constants.js";
import type { EventMeshMessage } from "../../../../typing/types.js";

function createTestMessage(
  overrides: Partial<EventMeshMessage> = {},
): EventMeshMessage {
  return {
    scope: "local",
    topic: "topic",
    event: "event",
    payload: {},
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

async function flushScheduler(): Promise<void> {
  await new Promise<void>((resolve) => queueMicrotask(resolve));
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function flushMicrotask(): Promise<void> {
  await new Promise<void>((resolve) => queueMicrotask(resolve));
}

describe("PerTopicDeliveryScheduler", () => {
  let consoleErrorSpy: ReturnType<typeof jest.spyOn>;

  beforeEach(() => {
    consoleErrorSpy = jest.spyOn(console, "error").mockImplementation(() => {});
  });

  afterEach(() => {
    consoleErrorSpy.mockRestore();
    jest.useRealTimers();
  });

  describe("scheduleDelivery guards and enqueue behavior", () => {
    it("returns immediately when matchingCallbacks is empty", async () => {
      const scheduler = new PerTopicDeliveryScheduler();

      scheduler.scheduleDelivery(createTestMessage(), new Set());
      await flushScheduler();
    });

    it("delivers a single message after async flush", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const callback = jest.fn();
      const message = createTestMessage({ topic: "inventory.updated" });

      scheduler.scheduleDelivery(message, new Set([callback]));
      await flushScheduler();

      expect(callback).toHaveBeenCalledTimes(1);
      expect(callback).toHaveBeenCalledWith(message);
    });

    it("does not invoke callbacks when first enqueue rejects on a new topic", async () => {
      const scheduler = new PerTopicDeliveryScheduler({
        localQueueMaxSize: 0,
      });
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "rejected" }),
        new Set([callback]),
      );
      await flushScheduler();

      expect(callback).not.toHaveBeenCalled();
    });

    it("does not drain when enqueue rejects on a known topic", async () => {
      const scheduler = new PerTopicDeliveryScheduler({
        localQueueMaxSize: 1,
        localQueueOverflowPolicy: "rejectIncoming",
      });
      const firstCallback = jest.fn();
      const rejectedCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "orders", event: "first" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "orders", event: "rejected" }),
        new Set([rejectedCallback]),
      );

      await flushScheduler();

      expect(firstCallback).toHaveBeenCalledTimes(1);
      expect(rejectedCallback).not.toHaveBeenCalled();
    });

    it("coalesces requestDrain when multiple topics are scheduled synchronously", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b" }),
        new Set([secondCallback]),
      );

      await flushScheduler();

      expect(firstCallback).toHaveBeenCalledTimes(1);
      expect(secondCallback).toHaveBeenCalledTimes(1);
    });
  });

  describe("round-robin and per-topic FIFO", () => {
    it("preserves FIFO within a single topic", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const deliveryOrder: string[] = [];
      const callback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(deliveredMessage.event);
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "orders", event: "first" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "orders", event: "second" }),
        new Set([callback]),
      );

      await flushScheduler();

      expect(deliveryOrder).toEqual(["first", "second"]);
    });

    it("interleaves delivery across topics", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const deliveryOrder: string[] = [];
      const callback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(
          `${deliveredMessage.topic}:${deliveredMessage.event}`,
        );
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a", event: "first" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a", event: "second" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b", event: "first" }),
        new Set([callback]),
      );

      await flushScheduler();

      expect(deliveryOrder).toEqual([
        "topic-a:first",
        "topic-b:first",
        "topic-a:second",
      ]);
    });

    it("does not duplicate rotation entries when re-publishing to the same topic mid-drain", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const innerCallback = jest.fn();
      const deliveryOrder: string[] = [];
      const outerCallback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(deliveredMessage.event);
        scheduler.scheduleDelivery(
          createTestMessage({ topic: "reentrant", event: "inner" }),
          new Set([innerCallback]),
        );
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "reentrant", event: "outer" }),
        new Set([outerCallback]),
      );

      await flushScheduler();

      expect(outerCallback).toHaveBeenCalledTimes(1);
      expect(innerCallback).toHaveBeenCalledTimes(1);
      expect(deliveryOrder).toEqual(["outer"]);
    });
  });

  describe("callback invocation and error isolation", () => {
    it("invokes all callbacks in the set with the same message", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();
      const message = createTestMessage({ payload: { value: 42 } });

      scheduler.scheduleDelivery(
        message,
        new Set([firstCallback, secondCallback]),
      );
      await flushScheduler();

      expect(firstCallback).toHaveBeenCalledWith(message);
      expect(secondCallback).toHaveBeenCalledWith(message);
    });

    it("continues delivering when one callback throws", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const callbackError = new Error("this callback failed");
      const failingCallback = jest.fn(() => {
        throw callbackError;
      });
      const healthyCallback = jest.fn();
      const message = createTestMessage();

      scheduler.scheduleDelivery(
        message,
        new Set([failingCallback, healthyCallback]),
      );
      await flushScheduler();

      expect(failingCallback).toHaveBeenCalledTimes(1);
      expect(healthyCallback).toHaveBeenCalledTimes(1);
      expect(consoleErrorSpy).toHaveBeenCalledWith(
        SUBSCRIBER_CALLBACK_ERROR,
        callbackError,
      );
    });
  });

  describe("constructor config and overflow", () => {
    it("calls onLocalMessageDropped when queue overflows with dropOldest", async () => {
      const onLocalMessageDropped = jest.fn();
      const scheduler = new PerTopicDeliveryScheduler({
        localQueueMaxSize: 1,
        localQueueOverflowPolicy: "dropOldest",
        onLocalMessageDropped,
      });
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();
      const droppedMessage = createTestMessage({
        topic: "orders",
        event: "dropped",
      });
      const keptMessage = createTestMessage({ topic: "orders", event: "kept" });

      scheduler.scheduleDelivery(droppedMessage, new Set([firstCallback]));
      scheduler.scheduleDelivery(keptMessage, new Set([secondCallback]));

      await flushScheduler();

      expect(onLocalMessageDropped).toHaveBeenCalledWith(droppedMessage);
      expect(firstCallback).not.toHaveBeenCalled();
      expect(secondCallback).toHaveBeenCalledWith(keptMessage);
    });
  });

  describe("yield and maxIterationsPerTick", () => {
    it("yields to the event loop when maxIterationsPerTick is exceeded", async () => {
      const scheduler = new PerTopicDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const deliveryOrder: string[] = [];
      const callback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(deliveredMessage.topic);
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-c" }),
        new Set([callback]),
      );

      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(deliveryOrder).toEqual(["topic-a"]);

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(2);
      expect(deliveryOrder).toEqual(["topic-a", "topic-b"]);

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(3);
      expect(deliveryOrder).toEqual(["topic-a", "topic-b", "topic-c"]);
    });

    it("does not request another drain when yield timeout fires on an empty rotation", async () => {
      const scheduler = new PerTopicDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b" }),
        new Set([callback]),
      );

      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(1);

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-c" }),
        new Set([callback]),
      );

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(3);

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();

      expect(callback).toHaveBeenCalledTimes(3);
    });
  });

  describe("clear", () => {
    it("clears all topic queues and prevents pending deliveries from running", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(createTestMessage(), new Set([callback]));
      scheduler.clear();
      await flushScheduler();

      expect(callback).not.toHaveBeenCalled();
    });

    it("clears pending yield timeout mid-yield", async () => {
      const clearTimeoutSpy = jest.spyOn(globalThis, "clearTimeout");
      const scheduler = new PerTopicDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b" }),
        new Set([secondCallback]),
      );

      await flushMicrotask();
      expect(firstCallback).toHaveBeenCalledTimes(1);

      scheduler.clear();
      expect(clearTimeoutSpy).toHaveBeenCalled();

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();

      expect(secondCallback).not.toHaveBeenCalled();
      clearTimeoutSpy.mockRestore();
    });
  });

  describe("rotation compaction", () => {
    it("compacts topic rotation after enough topics are processed", async () => {
      (
        PerTopicDeliveryScheduler as unknown as {
          HEAD_COMPACTION_THRESHOLD: number;
        }
      ).HEAD_COMPACTION_THRESHOLD = 2;

      const scheduler = new PerTopicDeliveryScheduler({
        maxIterationsPerTick: 10,
      });
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-a" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-b" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "topic-c" }),
        new Set([callback]),
      );

      await flushScheduler();

      expect(callback).toHaveBeenCalledTimes(3);

      (
        PerTopicDeliveryScheduler as unknown as {
          HEAD_COMPACTION_THRESHOLD: number;
        }
      ).HEAD_COMPACTION_THRESHOLD = 1024;
    });
  });

  describe("defensive continue branches", () => {
    it("skips falsy topic entries in rotation", async () => {
      const scheduler = new PerTopicDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "" }),
        new Set([callback]),
      );
      await flushMicrotask();

      expect(callback).not.toHaveBeenCalled();
    });

    it("skips topics with empty queues during drain", async () => {
      jest.resetModules();

      jest.unstable_mockModule("../../pendingMessageQueue.js", () => ({
        PendingMessageQueue: class MockPendingMessageQueue {
          get size(): number {
            return 0;
          }

          enqueue = jest.fn(() => true);

          dequeue = jest.fn(() => undefined);

          clear = jest.fn();
        },
      }));

      const { PerTopicDeliveryScheduler: MockedPerTopicDeliveryScheduler } =
        await import("../perTopicDeliveryScheduler.js");
      const scheduler = new MockedPerTopicDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "empty-queue" }),
        new Set([callback]),
      );
      await flushMicrotask();

      expect(callback).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../pendingMessageQueue.js");
      jest.resetModules();
    });

    it("continues draining when dequeue returns undefined despite pending size", async () => {
      jest.resetModules();

      let pendingSize = 1;

      jest.unstable_mockModule("../../pendingMessageQueue.js", () => ({
        PendingMessageQueue: class MockPendingMessageQueue {
          get size(): number {
            return pendingSize;
          }

          enqueue = jest.fn(() => {
            pendingSize = 1;
            return true;
          });

          dequeue = jest.fn(() => {
            pendingSize = 0;
            return undefined;
          });

          clear = jest.fn(() => {
            pendingSize = 0;
          });
        },
      }));

      const { PerTopicDeliveryScheduler: MockedPerTopicDeliveryScheduler } =
        await import("../perTopicDeliveryScheduler.js");
      const scheduler = new MockedPerTopicDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "undefined-dequeue" }),
        new Set([callback]),
      );
      await flushMicrotask();

      expect(callback).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../pendingMessageQueue.js");
      jest.resetModules();
    });
    it("returns undefined when rotation cursor is past the end", () => {
      type SchedulerInternals = {
        headIndexOfRotation: number;
        topicRotationOrder: string[];
        dequeueNextTopicInRotation: () => string | undefined;
      };

      const scheduler = new PerTopicDeliveryScheduler();
      const internals = scheduler as unknown as SchedulerInternals;
      internals.headIndexOfRotation = 1;
      internals.topicRotationOrder = [];

      expect(internals.dequeueNextTopicInRotation()).toBeUndefined();
    });
  });
});
