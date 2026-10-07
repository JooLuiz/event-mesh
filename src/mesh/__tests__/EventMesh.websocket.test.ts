import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { EventMesh } from "../EventMesh.js";
import {
  MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED,
  REQUIRED_WHENCONNECTED_CONFIG,
} from "../../mesh/constants/mesh.constants.js";
import {
  getCreatedWebSocketCount,
  getLatestWebSocket,
  openWebSocket,
} from "../utils/__tests__/meshWebSocketClient.test.helpers.js";
import {
  createTestMessage,
  createValidIncomingRawMessage,
  getEventMeshInternals,
  setupMockWebSocket,
  teardownMockWebSocket,
  TEST_TRACE_ID_FACTORY,
} from "./EventMesh.test.helpers.js";

describe("EventMesh websocket integration", () => {
  beforeEach(() => {
    setupMockWebSocket();
  });

  afterEach(() => {
    EventMesh.getInstance().close();
    teardownMockWebSocket();
  });

  it("connects WebSocket client on construction with default gateway url", () => {
    EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });

    expect(getCreatedWebSocketCount()).toBe(1);
    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });

  it("uses custom gatewayUrl and gatewayPort from config", () => {
    EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://custom-host",
      gatewayPort: 4000,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });

    expect(getLatestWebSocket().url).toBe("ws://custom-host:4000");
  });

  it("forwards getConnectionTicket to the WebSocket client", async () => {
    const getConnectionTicket = jest.fn(async () => "mesh-ticket");

    EventMesh.getInstance({
      enableWebSocket: true,
      getConnectionTicket,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    await Promise.resolve();

    expect(getConnectionTicket).toHaveBeenCalledTimes(1);
    expect(getLatestWebSocket().url).toBe(
      "ws://localhost:3002/?ticket=mesh-ticket",
    );
  });

  it("publish with distributed scope sends message through WebSocket when socket is open", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    mesh.subscribe("orders.created", "orderCreated", jest.fn());
    openWebSocket(getLatestWebSocket());

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "distributed",
    });

    expect(getLatestWebSocket().send).toHaveBeenCalledWith(
      expect.stringContaining('"scope":"distributed"'),
    );
  });

  it("publish with distributed scope does not send when WebSocket is disabled", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "distributed",
    });

    expect(getCreatedWebSocketCount()).toBe(0);
  });

  it("delivers incoming WebSocket messages to subscribers", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);

    getLatestWebSocket().onmessage?.({
      data: createValidIncomingRawMessage(),
    } as MessageEvent);

    expect(callback).toHaveBeenCalledTimes(1);
    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
      }),
    );
  });

  it("close closes the underlying WebSocket client", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    openWebSocket(getLatestWebSocket());

    mesh.close();

    expect(getLatestWebSocket().close).toHaveBeenCalled();
  });

  it("resolves whenConnected when the mesh WebSocket opens", async () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    const connectionPromise = mesh.whenConnected();

    openWebSocket(getLatestWebSocket());

    await expect(connectionPromise).resolves.toBeUndefined();
  });

  it("rejects whenConnected when WebSocket support is disabled", async () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });

    await expect(mesh.whenConnected()).rejects.toThrow(
      REQUIRED_WHENCONNECTED_CONFIG,
    );
  });

  it("forwards whenConnected timeout options to the WebSocket client", async () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    const internals = getEventMeshInternals(mesh);
    const webSocketClient = internals.webSocketClient;

    if (!webSocketClient) {
      throw new Error("Expected the WebSocket client to be initialized");
    }

    const whenConnectedSpy = jest
      .spyOn(webSocketClient, "whenConnected")
      .mockResolvedValue(undefined);

    await mesh.whenConnected({ timeoutMs: 123 });

    expect(whenConnectedSpy).toHaveBeenCalledWith({ timeoutMs: 123 });
  });

  it("throws MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED when publishing distributed with null client", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    getEventMeshInternals(mesh).webSocketClient = null;

    expect(() =>
      mesh.publish({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
        scope: "distributed",
      }),
    ).toThrow(MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED);
  });

  it("triggerMessageToSocket returns early when WebSocket is disabled", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: false });
    const internals = getEventMeshInternals(mesh);

    expect(() =>
      internals.triggerMessageToSocket(
        createTestMessage({ scope: "distributed" }),
      ),
    ).not.toThrow();
  });

  it("accepts custom pending message and reconnect configuration", () => {
    const onPendingMessageDropped = jest.fn();
    EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://localhost",
      gatewayPort: 3002,
      reconnectInitialDelayMs: 1000,
      reconnectMaxDelayMs: 10000,
      pendingMessagesMaxSize: 500,
      pendingMessagesOverflowPolicy: "replaceNewest",
      onPendingMessageDropped,
      deliverySchedulerConfig: { maxIterationsPerTick: 100 },
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });

    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });

  it("publish with distributed scope sends the assigned traceId through WebSocket", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    mesh.subscribe("orders.created", "orderCreated", jest.fn());
    openWebSocket(getLatestWebSocket());
    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "distributed",
    });
    const sentPayload = getLatestWebSocket().send.mock.calls[0]?.[0];
    expect(typeof sentPayload).toBe("string");
    expect(JSON.parse(sentPayload as string)).toEqual(
      expect.objectContaining({
        scope: "distributed",
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
        traceId: "test-trace-id",
      }),
    );
  });

  it("publish with distributed scope preserves an explicit traceId on WebSocket", () => {
    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    openWebSocket(getLatestWebSocket());
    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "distributed",
      traceId: "client-trace",
    });
    const sentPayload = getLatestWebSocket().send.mock.calls[0]?.[0];
    expect(JSON.parse(sentPayload as string)).toEqual(
      expect.objectContaining({
        traceId: "client-trace",
      }),
    );
  });
});
