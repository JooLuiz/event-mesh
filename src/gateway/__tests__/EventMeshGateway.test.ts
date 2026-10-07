import { afterEach, beforeEach, describe, expect, it, jest } from "@jest/globals";
import WebSocket from "ws";
import { EventMeshGateway } from "../EventMeshGateway.js";
import { INVALID_TOPIC_MESSAGE } from "../../constants/shared.constants.js";
import type { GatewayClientConnection } from "../typings/gatewayTypes.js";
import {
  EVENT_GATEWAY_ALREADY_STARTED,
  INVALID_PEER_REBROADCAST_POLICY,
} from "../constants/gateway.constants.js";
import {
  allocateGatewayPort,
  connectWebSocketClient,
  createValidDistributedRawMessage,
  resetGatewaySingleton,
  waitForMicrotask,
} from "./EventMeshGateway.test.helpers.js";

interface EventMeshGatewayInternals {
  connectedClients: Map<string, GatewayClientConnection>;
}

function getGatewayInternals(gateway: EventMeshGateway): EventMeshGatewayInternals {
  return gateway as unknown as EventMeshGatewayInternals;
}

describe("EventMeshGateway", () => {
  beforeEach(async () => {
    await resetGatewaySingleton();
  });

  afterEach(async () => {
    await resetGatewaySingleton();
  });

  it("returns the same singleton instance on repeated getInstance calls", () => {
    const firstInstance = EventMeshGateway.getInstance({ gatewayPort: 31001 });
    const secondInstance = EventMeshGateway.getInstance();

    expect(secondInstance).toBe(firstInstance);
  });

  it("throws when constructed with invalid config", () => {
    expect(() =>
      EventMeshGateway.getInstance({
        peerRebroadcastPolicy: "invalid" as "never",
      }),
    ).toThrow(INVALID_PEER_REBROADCAST_POLICY);
  });

  it("rejects start when gateway is already started", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    await expect(gateway.start()).rejects.toThrow(EVENT_GATEWAY_ALREADY_STARTED);
  });

  it("resolves stop when gateway was never started", async () => {
    const gateway = EventMeshGateway.getInstance({
      gatewayPort: allocateGatewayPort(),
    });

    await expect(gateway.stop()).resolves.toBeUndefined();
  });

  it("broadcasts valid messages to connected clients", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const clientMessage = jest.fn();
    const client = await connectWebSocketClient(gatewayPort);

    client.on("message", (rawData) => {
      clientMessage(JSON.parse(rawData.toString()));
    });

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "hello" },
    });

    await waitForMicrotask();

    expect(clientMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "chat.room",
        event: "messageSent",
        payload: { text: "hello" },
        scope: "distributed",
        origin: "gateway",
        traceId: expect.any(String),
      }),
    );
    client.close();
  });

  it("preserves an explicit publish traceId", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const clientMessage = jest.fn();
    const client = await connectWebSocketClient(gatewayPort);

    client.on("message", (rawData) => {
      clientMessage(JSON.parse(rawData.toString()));
    });

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "hello" },
      traceId: "given-trace-id",
    });

    await waitForMicrotask();

    expect(clientMessage).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "chat.room",
        event: "messageSent",
        traceId: "given-trace-id",
      }),
    );
    client.close();
  });

  it("does not auto-assign traceId when assignMessageTraceId is false", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      assignMessageTraceId: false,
    });
    await gateway.start();

    const clientMessage = jest.fn();
    const client = await connectWebSocketClient(gatewayPort);

    client.on("message", (rawData) => {
      clientMessage(JSON.parse(rawData.toString()));
    });

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "hello" },
    });

    await waitForMicrotask();

    expect(clientMessage).toHaveBeenCalledTimes(1);
    const deliveredMessage = clientMessage.mock.calls[0]?.[0] as {
      topic: string;
      event: string;
      traceId?: string;
    };
    expect(deliveredMessage.topic).toBe("chat.room");
    expect(deliveredMessage.event).toBe("messageSent");
    expect(deliveredMessage.traceId).toBeUndefined();
    client.close();
  });

  it("throws when publishing an invalid message", () => {
    const gateway = EventMeshGateway.getInstance({
      gatewayPort: allocateGatewayPort(),
    });

    expect(() =>
      gateway.publish({
        topic: "",
        event: "messageSent",
        payload: { text: "hello" },
      }),
    ).toThrow(INVALID_TOPIC_MESSAGE);
  });

  it("publishes only to the target client when targetClientId is provided", async () => {
    const gatewayPort = allocateGatewayPort();
    const connectedClientIds: string[] = [];
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      onClientConnect: (clientId) => {
        connectedClientIds.push(clientId);
      },
    });
    await gateway.start();

    const firstClient = await connectWebSocketClient(gatewayPort);
    const secondClient = await connectWebSocketClient(gatewayPort);
    const firstClientMessage = jest.fn();
    const secondClientMessage = jest.fn();

    firstClient.on("message", () => firstClientMessage());
    secondClient.on("message", () => secondClientMessage());

    await waitForMicrotask();

    expect(connectedClientIds).toHaveLength(2);

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "targeted" },
      targetClientId: connectedClientIds[0],
    });

    await waitForMicrotask();

    expect(firstClientMessage).toHaveBeenCalledTimes(1);
    expect(secondClientMessage).not.toHaveBeenCalled();

    firstClient.close();
    secondClient.close();
  });

  it("does not send when targetClientId is unknown or socket is not open", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const client = await connectWebSocketClient(gatewayPort);
    const clientMessage = jest.fn();
    client.on("message", () => clientMessage());

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "missing" },
      targetClientId: "unknown-client-id",
    });

    await waitForMicrotask();
    expect(clientMessage).not.toHaveBeenCalled();

    const internals = getGatewayInternals(gateway);
    const closedSocket = {
      readyState: WebSocket.CLOSED,
      OPEN: WebSocket.OPEN,
      send: jest.fn(),
      close: jest.fn(),
    } as unknown as WebSocket;
    internals.connectedClients.set("closed-client", {
      socket: closedSocket,
      credential: null,
    });

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "closed" },
      targetClientId: "closed-client",
    });

    expect(closedSocket.send).not.toHaveBeenCalled();
    client.close();
  });

  it("skips non-open clients when broadcasting", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const internals = getGatewayInternals(gateway);
    const closedSocket = {
      readyState: WebSocket.CLOSED,
      OPEN: WebSocket.OPEN,
      send: jest.fn(),
      close: jest.fn(),
    } as unknown as WebSocket;
    internals.connectedClients.set("closed-client", {
      socket: closedSocket,
      credential: null,
    });

    gateway.publish({
      topic: "chat.room",
      event: "messageSent",
      payload: { text: "broadcast" },
    });

    expect(closedSocket.send).not.toHaveBeenCalled();
  });

  it("delivers client messages to subscribers and supports unsubscribe", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const subscriber = jest.fn();
    const unsubscribe = gateway.subscribe("orders.created", "orderCreated", subscriber);
    const client = await connectWebSocketClient(gatewayPort);

    client.send(createValidDistributedRawMessage());
    await waitForMicrotask();

    expect(subscriber).toHaveBeenCalledTimes(1);
    expect(subscriber).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
      }),
    );

    unsubscribe();
    client.send(createValidDistributedRawMessage({ payload: { id: 2 } }));
    await waitForMicrotask();

    expect(subscriber).toHaveBeenCalledTimes(1);
    client.close();
  });

  it("throws when subscribing with invalid topic or event", () => {
    const gateway = EventMeshGateway.getInstance({
      gatewayPort: allocateGatewayPort(),
    });

    expect(() => gateway.subscribe("", "orderCreated", jest.fn())).toThrow(
      INVALID_TOPIC_MESSAGE,
    );
  });

  it("throws default subscription error when validation returns no message", async () => {
    jest.resetModules();
    jest.unstable_mockModule("../../utils/validateSubscription.js", () => ({
      validateSubscription: jest.fn(() => ({ isValid: false })),
    }));

    const { EventMeshGateway: GatewayClass } =
      await import("../EventMeshGateway.js");
    const { DEFAULT_INVALID_SUBSCRIPTION_ERROR } =
      await import("../../constants/shared.constants.js");
    const gateway = GatewayClass.getInstance({ gatewayPort: allocateGatewayPort() });

    expect(() => gateway.subscribe("topic", "event", jest.fn())).toThrow(
      DEFAULT_INVALID_SUBSCRIPTION_ERROR,
    );

    jest.unstable_unmockModule("../../utils/validateSubscription.js");
  });
});
