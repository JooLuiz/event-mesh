import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { EventMeshGateway } from "../../gateway/EventMeshGateway.js";
import { EventMesh } from "../EventMesh.js";
import {
  allocateGatewayPort,
  connectWebSocketClient,
  resetGatewaySingleton,
  waitForMicrotask,
} from "../../gateway/__tests__/EventMeshGateway.test.helpers.js";
import {
  getLatestBridgedWebSocket,
  installBridgedWebSocket,
  restoreBridgedWebSocket,
  waitForMeshWebSocketOpen,
} from "./EventMesh.gateway.integration.test.helpers.js";
import { TEST_TRACE_ID_FACTORY } from "./EventMesh.test.helpers.js";

describe("EventMesh gateway integration", () => {
  beforeEach(() => {
    installBridgedWebSocket();
  });

  afterEach(async () => {
    EventMesh.getInstance().close();
    await resetGatewaySingleton();
    restoreBridgedWebSocket();
  });

  it("delivers gateway publish messages to mesh subscribers over websocket", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://localhost",
      gatewayPort,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    await waitForMeshWebSocketOpen(mesh);

    const meshCallback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", meshCallback);

    gateway.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 42 },
    });
    await waitForMicrotask();

    expect(meshCallback).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 42 },
        scope: "distributed",
        origin: "gateway",
      }),
    );
  });

  it("rebroadcasts mesh distributed publishes to peer websocket clients", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      peerRebroadcastPolicy: "always",
    });
    await gateway.start();

    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://localhost",
      gatewayPort,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    await waitForMeshWebSocketOpen(mesh);

    const peerClient = await connectWebSocketClient(gatewayPort);
    const peerMessages = jest.fn<void, [Buffer]>();
    peerClient.on("message", peerMessages);

    const meshWebSocketMessages = jest.fn();
    const meshWebSocket = getLatestBridgedWebSocket();
    const previousOnMessage = meshWebSocket.onmessage;
    meshWebSocket.onmessage = (messageEvent) => {
      meshWebSocketMessages(messageEvent.data);
      previousOnMessage?.(messageEvent);
    };

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 7 },
      scope: "distributed",
      broadcastToPeers: true,
    });
    await waitForMicrotask();

    expect(peerMessages).toHaveBeenCalledTimes(1);
    expect(
      JSON.parse(peerMessages.mock.calls[0]?.[0]?.toString() ?? ""),
    ).toEqual(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 7 },
        scope: "distributed",
      }),
    );
    expect(meshWebSocketMessages).not.toHaveBeenCalled();

    peerClient.close();
  });

  it("notifies gateway subscribers when mesh publishes distributed messages", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const gatewaySubscriber = jest.fn();
    gateway.subscribe("orders.created", "orderCreated", gatewaySubscriber);

    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://localhost",
      gatewayPort,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    await waitForMeshWebSocketOpen(mesh);

    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 9 },
      scope: "distributed",
    });
    await waitForMicrotask();

    expect(gatewaySubscriber).toHaveBeenCalledTimes(1);
    expect(gatewaySubscriber).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 9 },
        origin: "mesh",
        sourceClientId: expect.any(String),
      }),
    );
  });

  it("does not deliver malformed websocket payloads to mesh subscribers", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({ gatewayPort });
    await gateway.start();

    const mesh = EventMesh.getInstance({
      enableWebSocket: true,
      gatewayUrl: "ws://localhost",
      gatewayPort,
      traceIdFactory: TEST_TRACE_ID_FACTORY,
    });
    await waitForMeshWebSocketOpen(mesh);

    const meshCallback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", meshCallback);

    const rogueClient = await connectWebSocketClient(gatewayPort);
    rogueClient.send("{ invalid json");
    await waitForMicrotask();

    expect(meshCallback).not.toHaveBeenCalled();

    rogueClient.close();
  });
});
