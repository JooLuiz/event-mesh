import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { EventMesh } from "../EventMesh.js";
import { MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED } from "../../mesh/constants/mesh.constants.js";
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
    EventMesh.getInstance({ enableWebSocket: true });

    expect(getCreatedWebSocketCount()).toBe(1);
    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });

  it("uses custom gatewayUrl and gatewayPort from config", () => {
    EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://custom-host",
      gatewayPort: 4000,
    });

    expect(getLatestWebSocket().url).toBe("ws://custom-host:4000");
  });

  it("publish with distributed scope sends message through WebSocket when socket is open", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: true });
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
    const mesh = EventMesh.getInstance({ enableWebSocket: true });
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
    const mesh = EventMesh.getInstance({ enableWebSocket: true });
    openWebSocket(getLatestWebSocket());

    mesh.close();

    expect(getLatestWebSocket().close).toHaveBeenCalled();
  });

  it("throws MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED when publishing distributed with null client", () => {
    const mesh = EventMesh.getInstance({ enableWebSocket: true });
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
      pendingMessagesOverflowPolicy: "dropNewest",
      onPendingMessageDropped,
      deliverySchedulerConfig: { maxIterationsPerTick: 100 },
    });

    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });
});
