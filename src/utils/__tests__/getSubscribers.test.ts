import { describe, expect, it, jest } from "@jest/globals";
import { getSubscribersToBeTriggered } from "../getSubscribers.js";
import { registerSubscriber } from "../registerSubscriber.js";
import type { EventMeshMessage } from "../../typing/types.js";

type MessageCallback = (message: EventMeshMessage) => void;
type SubscribersMap = Map<string, Map<string, Set<MessageCallback>>>;

const createMessage = (topic: string, event: string): EventMeshMessage => ({
  scope: "local",
  topic,
  event,
  payload: { id: 1 },
  broadcastToPeers: false,
  timestamp: Date.now(),
  origin: "mesh",
});

describe("getSubscribersToBeTriggered", () => {
  it("returns empty set when subscribers map is empty", () => {
    const subscribers: SubscribersMap = new Map();
    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.size).toBe(0);
  });

  it("returns empty set when no subscription matches", () => {
    const subscribers: SubscribersMap = new Map();
    const subscriberCallback = jest.fn();

    registerSubscriber(
      subscribers,
      "inventory.updated",
      "stockChanged",
      subscriberCallback,
    );

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.size).toBe(0);
    expect(matchingCallbacks.has(subscriberCallback)).toBe(false);
  });

  it("returns callbacks for match subscriptions", () => {
    const subscribers: SubscribersMap = new Map();
    const subscriberCallback = jest.fn();
    const subscriberCallback1 = jest.fn();
    const subscriberCallback2 = jest.fn();

    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreated",
      subscriberCallback,
    );

    registerSubscriber(
      subscribers,
      "orders.updated",
      "orderCreated",
      subscriberCallback1,
    );

    registerSubscriber(
      subscribers,
      "orders.created",
      "orderCreatedLog",
      subscriberCallback2,
    );

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.has(subscriberCallback)).toBe(true);
    expect(matchingCallbacks.has(subscriberCallback1)).toBe(false);
    expect(matchingCallbacks.has(subscriberCallback2)).toBe(false);
  });

  it("returns all callbacks registered for the same topic and event", () => {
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

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.has(firstCallback)).toBe(true);
    expect(matchingCallbacks.has(secondCallback)).toBe(true);
    expect(matchingCallbacks.size).toBe(2);
  });

  it("returns callbacks for topic multi-word wildcard in subscriptions", () => {
    const subscribers: SubscribersMap = new Map();
    const subscriberCallback = jest.fn();
    const subscriberCallback2 = jest.fn();
    const subscriberCallback3 = jest.fn();

    registerSubscriber(
      subscribers,
      "orders.#",
      "orderCreated",
      subscriberCallback,
    );

    registerSubscriber(
      subscribers,
      "orders.#.created",
      "*",
      subscriberCallback2,
    );

    registerSubscriber(subscribers, "ecommerce.#", "*", subscriberCallback3);

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.us.ecommerce.created", "orderCreated"),
    );
    expect(matchingCallbacks.has(subscriberCallback)).toBe(true);
    expect(matchingCallbacks.has(subscriberCallback2)).toBe(true);
    expect(matchingCallbacks.has(subscriberCallback3)).toBe(false);
  });

  it("returns callbacks for topic single-word wildcard in subscriptions", () => {
    const subscribers: SubscribersMap = new Map();
    const subscriberCallback = jest.fn();
    const subscriberCallback1 = jest.fn();

    registerSubscriber(
      subscribers,
      "orders.us.*",
      "orderCreated",
      subscriberCallback,
    );

    registerSubscriber(subscribers, "orders.*", "*", subscriberCallback1);

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.us.created", "orderCreated"),
    );
    expect(matchingCallbacks.has(subscriberCallback)).toBe(true);
    expect(matchingCallbacks.has(subscriberCallback1)).toBe(false);
  });

  it("returns callbacks for event wildcard in subscriptions", () => {
    const subscribers: SubscribersMap = new Map();
    const subscriberCallback = jest.fn();

    registerSubscriber(subscribers, "orders.created", "*", subscriberCallback);

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.has(subscriberCallback)).toBe(true);
  });

  it("skips topic patterns with a missing event map", () => {
    const subscribers: SubscribersMap = new Map();
    const validCallback = jest.fn();

    registerSubscriber(
      subscribers,
      "inventory.updated",
      "stockChanged",
      validCallback,
    );
    subscribers.set(
      "orders.created",
      undefined as unknown as Map<string, Set<MessageCallback>>,
    );

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.size).toBe(0);
    expect(matchingCallbacks.has(validCallback)).toBe(false);
  });

  it("skips event patterns with a missing callback set", () => {
    const eventMap = new Map<string, Set<MessageCallback>>();
    eventMap.set("*", undefined as unknown as Set<MessageCallback>);
    const subscribers: SubscribersMap = new Map([["orders.created", eventMap]]);

    const matchingCallbacks = getSubscribersToBeTriggered(
      subscribers,
      createMessage("orders.created", "orderCreated"),
    );
    expect(matchingCallbacks.size).toBe(0);
  });
});
