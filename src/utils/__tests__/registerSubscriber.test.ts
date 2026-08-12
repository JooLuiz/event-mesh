import { describe, expect, it, jest } from "@jest/globals";
import { registerSubscriber } from "../registerSubscriber.js";

type MessageCallback = jest.Mock;
type SubscribersMap = Map<string, Map<string, Set<MessageCallback>>>;

describe("registerSubscriber", () => {
  it("registers callback on new topic and event", () => {
    const subscribers: SubscribersMap = new Map();
    const callback = jest.fn();

    registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

    expect(subscribers.has("orders.created")).toBe(true);
    const topicMap = subscribers.get("orders.created");
    expect(topicMap?.has("orderCreated")).toBe(true);
    expect(topicMap?.get("orderCreated")?.has(callback)).toBe(true);
  });

  it("registers callback on existing topic with new event", () => {
    const subscribers: SubscribersMap = new Map();
    const firstCallback = jest.fn();
    const secondCallback = jest.fn();

    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      firstCallback,
    );
    registerSubscriber(
      subscribers,
      "orders.created",
      "orderUpdated",
      secondCallback,
    );

    const topicMap = subscribers.get("orders.created");
    expect(topicMap?.size).toBe(2);
    expect(topicMap?.get("orderCreated")?.has(firstCallback)).toBe(true);
    expect(topicMap?.get("orderUpdated")?.has(secondCallback)).toBe(true);
  });

  it("registers multiple callbacks on same topic and event", () => {
    const subscribers: SubscribersMap = new Map();
    const firstCallback = jest.fn();
    const secondCallback = jest.fn();

    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      firstCallback,
    );
    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      secondCallback,
    );

    const callbacks = subscribers.get("orders.created")?.get("orderCreated");
    expect(callbacks?.size).toBe(2);
    expect(callbacks?.has(firstCallback)).toBe(true);
    expect(callbacks?.has(secondCallback)).toBe(true);
  });

  it("removes callback but keeps event when other callbacks remain", () => {
    const subscribers: SubscribersMap = new Map();
    const callbackA = jest.fn();
    const callbackB = jest.fn();

    const unsubscribeA = registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      callbackA,
    );
    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      callbackB,
    );

    unsubscribeA();

    const callbacks = subscribers.get("orders.created")?.get("orderCreated");
    expect(callbacks?.has(callbackA)).toBe(false);
    expect(callbacks?.has(callbackB)).toBe(true);
    expect(subscribers.has("orders.created")).toBe(true);
  });

  it("removes event key when last callback for that event is unsubscribed", () => {
    const subscribers: SubscribersMap = new Map();
    const orderCreatedCallback = jest.fn();
    const orderUpdatedCallback = jest.fn();

    const unsubscribeOrderCreated = registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      orderCreatedCallback,
    );
    registerSubscriber(
      subscribers,
      "orders.created",
      "orderUpdated",
      orderUpdatedCallback,
    );

    unsubscribeOrderCreated();

    const topicMap = subscribers.get("orders.created");
    expect(topicMap?.has("orderCreated")).toBe(false);
    expect(topicMap?.has("orderUpdated")).toBe(true);
    expect(subscribers.has("orders.created")).toBe(true);
  });

  it("removes topic key when last event is unsubscribed", () => {
    const subscribers: SubscribersMap = new Map();
    const callback = jest.fn();

    const unsubscribe = registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      callback,
    );
    unsubscribe();

    expect(subscribers.size).toBe(0);
  });

  it("is safe to call unsubscribe twice", () => {
    const subscribers: SubscribersMap = new Map();
    const callback = jest.fn();

    const unsubscribe = registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      callback,
    );

    unsubscribe();
    unsubscribe();

    expect(subscribers.size).toBe(0);
  });

  it("skips map cleanup when topic map was replaced", () => {
    const subscribers: SubscribersMap = new Map();
    const callback = jest.fn();

    const unsubscribe = registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      callback,
    );
    subscribers.set("orders.created", new Map());

    unsubscribe();

    expect(subscribers.has("orders.created")).toBe(true);
    expect(subscribers.get("orders.created")?.size).toBe(0);
  });
});
