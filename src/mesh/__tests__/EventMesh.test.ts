import { afterEach, describe, expect, it, jest } from "@jest/globals";
import { EventMesh } from "../EventMesh.js";
import {
  INVALID_DELIVERY_MODE,
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_TOPIC_MESSAGE,
} from "../../utils/constants.js";

describe("EventMesh", () => {
  afterEach(() => {
    EventMesh.getInstance().close();
  });

  it("delivers published messages to subscribers", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("inventory.updated", "stockChanged", callback);
    mesh.publish("inventory.updated", "stockChanged", { qty: 10 }, "local");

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
      mesh.publish("invalid..topic", "event", { ok: false }, "local"),
    ).toThrow();

    expect(() =>
      mesh.publish("invalid.#", "event", { ok: false }, "local"),
    ).toThrow();
  });

  it("unsubscribes via returned cleanup function", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    const unsubscribe = mesh.subscribe("topic", "event", callback);
    unsubscribe();

    mesh.publish("topic", "event", { ok: true }, "local");
    expect(callback).not.toHaveBeenCalled();
  });

  it("returns the same singleton instance on repeated getInstance calls", () => {
    const firstInstance = EventMesh.getInstance({ enableWebSocket: false });
    const secondInstance = EventMesh.getInstance();

    expect(secondInstance).toBe(firstInstance);
  });

  it("throws when constructed with invalid config", () => {
    expect(() =>
      EventMesh.getInstance({ deliveryMode: "invalid" }),
    ).toThrow(INVALID_DELIVERY_MODE);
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
    newMesh.publish("topic", "event", { ok: true }, "local");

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

    mesh.publish(
      "orders.created",
      "orderCreated",
      { id: 1 },
      "local",
      { broadcastToPeers: true },
    );

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({ broadcastToPeers: true }),
    );
  });

  it("publish defaults scope to local when omitted", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const callback = jest.fn();
    mesh.subscribe("topic", "event", callback);

    mesh.publish("topic", "event", { ok: true });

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
      mesh.publish("topic", "event", { ok: true }, "local"),
    ).not.toThrow();
  });

  it("creates mesh with perTopic delivery mode", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: false,
      deliveryMode: "perTopic",
    });

    expect(() =>
      mesh.publish("topic", "event", { ok: true }, "local"),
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

      mesh.publish("orders.created", "orderCreated", { id: 1 }, "local");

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

      mesh.publish("orders.us", "orderCreated", { id: 1 }, "local");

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

      mesh.publish("inventory.updated", "stockChanged", { qty: 1 }, "local");

      expect(callback).not.toHaveBeenCalled();
    });
  });
});
