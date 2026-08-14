import { afterEach, describe, expect, it, jest } from "@jest/globals";
import { EventMesh } from "../EventMesh.js";
import {
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_TOPIC_MESSAGE,
} from "../../constants/shared.constants.js";
import { INVALID_DELIVERY_MODE } from "../../mesh/constants/mesh.constants.js";

describe("EventMesh", () => {
  afterEach(() => {
    EventMesh.getInstance().close();
  });

  it("delivers published messages to subscribers", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("inventory.updated", "stockChanged", callback);
    mesh.publish({
      topic: "inventory.updated",
      event: "stockChanged",
      payload: { qty: 10 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledTimes(1);
    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "inventory.updated",
        event: "stockChanged",
        payload: { qty: 10 },
        scope: "local",
      }),
    );
  });

  it("throws when publishing invalid message", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });

    expect(() =>
      mesh.publish({
        topic: "invalid..topic",
        event: "event",
        payload: { ok: false },
        scope: "local",
      }),
    ).toThrow();

    expect(() =>
      mesh.publish({
        topic: "invalid.#",
        event: "event",
        payload: { ok: false },
        scope: "local",
      }),
    ).toThrow();
  });

  it("unsubscribes via returned cleanup function", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    const unsubscribe = mesh.subscribe("topic", "event", callback);
    unsubscribe();

    mesh.publish({
      topic: "topic",
      event: "event",
      payload: { ok: true },
      scope: "local",
    });
    expect(callback).not.toHaveBeenCalled();
  });

  it("returns the same singleton instance on repeated getInstance calls", () => {
    const firstInstance = EventMesh.getInstance({ enableWebSocket: false });
    const secondInstance = EventMesh.getInstance();

    expect(secondInstance).toBe(firstInstance);
  });

  it("throws when constructed with invalid config", () => {
    expect(() => EventMesh.getInstance({ deliveryMode: "invalid" })).toThrow(
      INVALID_DELIVERY_MODE,
    );
  });

  it("throws when subscribing with invalid topic or event", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });

    expect(() => mesh.subscribe("", "orderCreated")).toThrow(
      INVALID_TOPIC_MESSAGE,
    );
    expect(() => mesh.subscribe("orders.created", "test*")).toThrow(
      INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
    );
  });

  it("close clears subscribers so later publishes do not deliver", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("topic", "event", callback);
    mesh.close();

    const newMesh = EventMesh.getInstance({ enableWebSocket: false });
    newMesh.publish({
      topic: "topic",
      event: "event",
      payload: { ok: true },
      scope: "local",
    });

    expect(callback).not.toHaveBeenCalled();
  });

  it("close resets singleton so a new instance can be created", () => {
    const firstInstance = EventMesh.getInstance({ enableWebSocket: false });
    firstInstance.close();

    const secondInstance = EventMesh.getInstance({ enableWebSocket: false });

    expect(secondInstance).not.toBe(firstInstance);
  });

  it("publish with broadcastToPeers option succeeds for valid boolean", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "local",
      broadcastToPeers: true,
    });

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({ broadcastToPeers: true }),
    );
  });

  it("does not auto-assign traceId when websockets are disabled by default", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledTimes(1);
    const deliveredMessage = callback.mock.calls[0]?.[0] as {
      topic: string;
      traceId?: string;
    };
    expect(deliveredMessage.topic).toBe("orders.created");
    expect(deliveredMessage.traceId).toBeUndefined();
  });

  it("assigns a generated traceId when assignMessageTraceId is enabled", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      assignMessageTraceId: true,
      traceIdFactory: () => "mesh-generated-trace",
    });
    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        traceId: "mesh-generated-trace",
      }),
    );
  });

  it("preserves an explicit publish traceId when assignMessageTraceId is enabled", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      assignMessageTraceId: true,
      traceIdFactory: () => "mesh-generated-trace",
    });
    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "local",
      traceId: "client-trace",
    });

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        traceId: "client-trace",
      }),
    );
  });

  it("publish defaults scope to local when omitted", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("topic", "event", callback);

    mesh.publish({ topic: "topic", event: "event", payload: { ok: true } });

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({ scope: "local" }),
    );
  });

  it("creates mesh with sequential delivery mode", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      deliveryMode: "sequential",
    });

    expect(() =>
      mesh.publish({
        topic: "topic",
        event: "event",
        payload: { ok: true },
        scope: "local",
      }),
    ).not.toThrow();
  });

  it("creates mesh with perTopic delivery mode", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      deliveryMode: "perTopic",
    });

    expect(() =>
      mesh.publish({
        topic: "topic",
        event: "event",
        payload: { ok: true },
        scope: "local",
      }),
    ).not.toThrow();
  });

  it("close can be called twice without throwing", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });

    mesh.close();
    expect(() => mesh.close()).not.toThrow();
  });

  describe("wildcard subscriptions", () => {
    it("delivers to topic multi-word wildcard subscribers", () => {
      const mesh = EventMesh.getInstance({ enableWebSocket: false });
      const callback = jest.fn();
      mesh.subscribe("orders.#", "*", callback);

      mesh.publish({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
        scope: "local",
      });

      expect(callback).toHaveBeenCalledWith(
        expect.objectContaining({
          topic: "orders.created",
          event: "orderCreated",
        }),
      );
    });

    it("delivers to topic single-word wildcard subscribers", () => {
      const mesh = EventMesh.getInstance({ enableWebSocket: false });
      const callback = jest.fn();
      mesh.subscribe("orders.*", "*", callback);

      mesh.publish({
        topic: "orders.us",
        event: "orderCreated",
        payload: { id: 1 },
        scope: "local",
      });

      expect(callback).toHaveBeenCalledWith(
        expect.objectContaining({
          topic: "orders.us",
          event: "orderCreated",
        }),
      );
    });

    it("does not deliver when wildcard subscription does not match", () => {
      const mesh = EventMesh.getInstance({ enableWebSocket: false });
      const callback = jest.fn();
      mesh.subscribe("orders.#", "*", callback);

      mesh.publish({
        topic: "inventory.updated",
        event: "stockChanged",
        payload: { qty: 1 },
        scope: "local",
      });

      expect(callback).not.toHaveBeenCalled();
    });
  });
});
