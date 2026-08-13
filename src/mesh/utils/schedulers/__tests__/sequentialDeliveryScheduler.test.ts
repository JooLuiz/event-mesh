import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { SequentialDeliveryScheduler } from "../sequentialDeliveryScheduler.js";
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

describe("SequentialDeliveryScheduler", () => {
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
      const scheduler = new SequentialDeliveryScheduler();
      const message = createTestMessage();

      scheduler.scheduleDelivery(message, new Set());

      await flushScheduler();
    });

    it("delivers a single message after microtask flush", async () => {
      const scheduler = new SequentialDeliveryScheduler();
      const callback = jest.fn();
      const message = createTestMessage({ topic: "inventory.updated" });

      scheduler.scheduleDelivery(message, new Set([callback]));
      await flushScheduler();

      expect(callback).toHaveBeenCalledTimes(1);
      expect(callback).toHaveBeenCalledWith(message);
    });

    it("delivers multiple messages in FIFO order", async () => {
      const scheduler = new SequentialDeliveryScheduler();
      const deliveryOrder: string[] = [];
      const callback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(deliveredMessage.topic);
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "second" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "third" }),
        new Set([callback]),
      );

      await flushScheduler();

      expect(deliveryOrder).toEqual(["first", "second", "third"]);
    });

    it("coalesces drain requests when multiple deliveries are scheduled synchronously", async () => {
      const scheduler = new SequentialDeliveryScheduler();
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "second" }),
        new Set([secondCallback]),
      );

      await flushScheduler();

      expect(firstCallback).toHaveBeenCalledTimes(1);
      expect(secondCallback).toHaveBeenCalledTimes(1);
    });

    it("does not invoke callbacks when enqueue rejects incoming message", async () => {
      const scheduler = new SequentialDeliveryScheduler({
        localQueueMaxSize: 1,
        localQueueOverflowPolicy: "rejectIncoming",
      });
      const firstCallback = jest.fn();
      const rejectedCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "rejected" }),
        new Set([rejectedCallback]),
      );

      await flushScheduler();

      expect(firstCallback).toHaveBeenCalledTimes(1);
      expect(rejectedCallback).not.toHaveBeenCalled();
    });
  });

  describe("callback invocation and error isolation", () => {
    it("invokes all callbacks in the set with the same message", async () => {
      const scheduler = new SequentialDeliveryScheduler();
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
      const scheduler = new SequentialDeliveryScheduler();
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

  describe("constructor config and overflow callback", () => {
    it("calls onLocalMessageDropped when queue overflows with dropOldest", async () => {
      const onLocalMessageDropped = jest.fn();
      const scheduler = new SequentialDeliveryScheduler({
        localQueueMaxSize: 1,
        localQueueOverflowPolicy: "dropOldest",
        onLocalMessageDropped,
      });
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();
      const droppedMessage = createTestMessage({ topic: "dropped" });
      const keptMessage = createTestMessage({ topic: "kept" });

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
      const scheduler = new SequentialDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const deliveryOrder: string[] = [];
      const callback = jest.fn((deliveredMessage: EventMeshMessage) => {
        deliveryOrder.push(deliveredMessage.topic);
      });

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "second" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "third" }),
        new Set([callback]),
      );

      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(1);
      expect(deliveryOrder).toEqual(["first"]);

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(2);
      expect(deliveryOrder).toEqual(["first", "second"]);

      await new Promise<void>((resolve) => setTimeout(resolve, 0));
      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(3);
      expect(deliveryOrder).toEqual(["first", "second", "third"]);
    });

    it("does not request another drain when yield timeout fires on an empty queue", async () => {
      const scheduler = new SequentialDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const callback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([callback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "second" }),
        new Set([callback]),
      );

      await flushMicrotask();
      expect(callback).toHaveBeenCalledTimes(1);

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "third" }),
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
    it("clears the queue and prevents pending deliveries from running", async () => {
      const scheduler = new SequentialDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(createTestMessage(), new Set([callback]));
      scheduler.clear();
      await flushScheduler();

      expect(callback).not.toHaveBeenCalled();
    });

    it("clears pending yield timeout mid-yield", async () => {
      const clearTimeoutSpy = jest.spyOn(globalThis, "clearTimeout");
      const scheduler = new SequentialDeliveryScheduler({
        maxIterationsPerTick: 1,
      });
      const firstCallback = jest.fn();
      const secondCallback = jest.fn();

      scheduler.scheduleDelivery(
        createTestMessage({ topic: "first" }),
        new Set([firstCallback]),
      );
      scheduler.scheduleDelivery(
        createTestMessage({ topic: "second" }),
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

  describe("defensive dequeue branch", () => {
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

      const { SequentialDeliveryScheduler: MockedSequentialDeliveryScheduler } =
        await import("../sequentialDeliveryScheduler.js");
      const scheduler = new MockedSequentialDeliveryScheduler();
      const callback = jest.fn();

      scheduler.scheduleDelivery(createTestMessage(), new Set([callback]));
      await flushMicrotask();

      expect(callback).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../pendingMessageQueue.js");
      jest.resetModules();
    });
  });
});
