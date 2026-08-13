import { afterEach, describe, expect, it, jest } from "@jest/globals";
import { EventMesh } from "../EventMesh.js";
import type { EventMeshMessage } from "../../typing/types.js";

async function flushDelivery(): Promise<void> {
  await new Promise<void>((resolve) => queueMicrotask(resolve));
  await new Promise<void>((resolve) => setImmediate(resolve));
}

async function waitForDeliveryDelay(milliseconds = 10): Promise<void> {
  await new Promise<void>((resolve) => setTimeout(resolve, milliseconds));
}

describe("EventMesh delivery modes", () => {
  afterEach(() => {
    EventMesh.getInstance().close();
  });

  it("delivers synchronously before async flushes when using default mode", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("topic", "event", callback);

    mesh.publish({
      topic: "topic",
      event: "event",
      payload: { id: 1 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledTimes(1);
  });

  it("preserves global FIFO ordering for sequential delivery mode", async () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      deliveryMode: "sequential",
    });
    const deliveryOrder: string[] = [];
    const callback = jest.fn((message: EventMeshMessage) => {
      deliveryOrder.push(`message-${message.payload.id as number}`);
    });

    mesh.subscribe("topic", "event", callback);
    mesh.publish({
      topic: "topic",
      event: "event",
      payload: { id: 1 },
      scope: "local",
    });
    mesh.publish({
      topic: "topic",
      event: "event",
      payload: { id: 2 },
      scope: "local",
    });
    mesh.publish({
      topic: "topic",
      event: "event",
      payload: { id: 3 },
      scope: "local",
    });

    await flushDelivery();

    expect(deliveryOrder).toEqual(["message-1", "message-2", "message-3"]);
  });

  it("preserves per-topic ordering while interleaving across topics", async () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      deliveryMode: "perTopic",
    });
    const deliveryOrder: string[] = [];
    const callback = jest.fn(async (message: EventMeshMessage) => {
      deliveryOrder.push(`${message.topic}:${message.payload.id as number}`);
      await waitForDeliveryDelay();
    });

    mesh.subscribe("topic-a", "event", callback);
    mesh.subscribe("topic-b", "event", callback);

    mesh.publish({
      topic: "topic-a",
      event: "event",
      payload: { id: 1 },
      scope: "local",
    });

    mesh.publish({
      topic: "topic-b",
      event: "event",
      payload: { id: 1 },
      scope: "local",
    });

    mesh.publish({
      topic: "topic-a",
      event: "event",
      payload: { id: 2 },
      scope: "local",
    });

    mesh.publish({
      topic: "topic-b",
      event: "event",
      payload: { id: 2 },
      scope: "local",
    });

    await flushDelivery();
    await waitForDeliveryDelay();

    expect(deliveryOrder).toEqual([
      "topic-a:1",
      "topic-b:1",
      "topic-a:2",
      "topic-b:2",
    ]);
  });
});
