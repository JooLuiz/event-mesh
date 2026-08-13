import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { WebSocketServer } from "ws";
import { EventMeshGateway } from "../EventMeshGateway.js";
import { PORT_ALREADY_IN_USE } from "../constants/gateway.constants.js";
import {
  allocateGatewayPort,
  connectWebSocketClient,
  resetGatewaySingleton,
  waitForMicrotask,
} from "./EventMeshGateway.test.helpers.js";

describe("EventMeshGateway websocket integration", () => {
  beforeEach(async () => {
    await resetGatewaySingleton();
  });

  afterEach(async () => {
    await resetGatewaySingleton();
  });

  it("invokes onClientConnect and onClientDisconnect callbacks", async () => {
    const gatewayPort = allocateGatewayPort();
    const onClientConnect = jest.fn();
    const onClientDisconnect = jest.fn();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      onClientConnect,
      onClientDisconnect,
    });
    await gateway.start();

    const client = await connectWebSocketClient(gatewayPort);
    await waitForMicrotask();

    expect(onClientConnect).toHaveBeenCalledTimes(1);
    expect(typeof onClientConnect.mock.calls[0]?.[0]).toBe("string");

    client.close();
    await waitForMicrotask();

    expect(onClientDisconnect).toHaveBeenCalledTimes(1);
    expect(onClientDisconnect.mock.calls[0]?.[0]).toBe(
      onClientConnect.mock.calls[0]?.[0],
    );
  });

  it("invokes onMessageError when client sends invalid data", async () => {
    const gatewayPort = allocateGatewayPort();
    const onMessageError = jest.fn();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      onMessageError,
    });
    await gateway.start();

    const client = await connectWebSocketClient(gatewayPort);
    client.send("{ invalid json");
    await waitForMicrotask();

    expect(onMessageError).toHaveBeenCalledTimes(1);
    expect(onMessageError.mock.calls[0]?.[1]).toBeInstanceOf(Error);
    client.close();
  });

  it("invokes onSubscriberError for sync and async subscriber failures", async () => {
    const gatewayPort = allocateGatewayPort();
    const onSubscriberError = jest.fn();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      onSubscriberError,
    });
    await gateway.start();

    gateway.subscribe("orders.created", "syncFail", () => {
      throw new Error("sync failure");
    });
    gateway.subscribe("orders.created", "asyncFail", async () => {
      throw new Error("async failure");
    });

    const client = await connectWebSocketClient(gatewayPort);
    client.send(
      JSON.stringify({
        scope: "distributed",
        topic: "orders.created",
        event: "syncFail",
        payload: { id: 1 },
        origin: "mesh",
        broadcastToPeers: false,
        timestamp: Date.now(),
      }),
    );
    await waitForMicrotask();

    expect(onSubscriberError).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "syncFail",
        error: expect.any(Error),
      }),
    );

    client.send(
      JSON.stringify({
        scope: "distributed",
        topic: "orders.created",
        event: "asyncFail",
        payload: { id: 2 },
        origin: "mesh",
        broadcastToPeers: false,
        timestamp: Date.now(),
      }),
    );
    await waitForMicrotask(100);

    expect(onSubscriberError).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "asyncFail",
        error: expect.any(Error),
      }),
    );
    client.close();
  });

  it("rejects start when port is already in use", async () => {
    const gatewayPort = allocateGatewayPort();
    const blockingServer = new WebSocketServer({ port: gatewayPort });

    await new Promise<void>((resolve) => {
      blockingServer.once("listening", resolve);
    });

    const gateway = EventMeshGateway.getInstance({ gatewayPort });

    await expect(gateway.start()).rejects.toThrow(
      PORT_ALREADY_IN_USE(gatewayPort),
    );

    await new Promise<void>((resolve, reject) => {
      blockingServer.close((error) => {
        if (error) reject(error);
        else resolve();
      });
    });
  });
});

describe("EventMeshGateway websocket mocks", () => {
  beforeEach(() => {
    jest.resetModules();
  });

  afterEach(async () => {
    jest.restoreAllMocks();
    jest.unstable_unmockModule("ws");
    await resetGatewaySingleton();
  });

  it("rejects start on non-EADDRINUSE server errors", async () => {
    const genericError = new Error("server failed") as NodeJS.ErrnoException;
    genericError.code = "EACCES";

    class MockWebSocket {}

    jest.unstable_mockModule("ws", () => ({
      default: MockWebSocket,
      WebSocket: MockWebSocket,
      WebSocketServer: class MockWebSocketServer {
        once(event: string, handler: (error: Error) => void) {
          if (event === "error") {
            queueMicrotask(() => handler(genericError));
          }
        }
      },
    }));

    const { EventMeshGateway: GatewayClass } =
      await import("../EventMeshGateway.js");
    const gateway = GatewayClass.getInstance({ gatewayPort: 32001 });

    await expect(gateway.start()).rejects.toThrow("server failed");
  });

  it("rejects stop when server close returns an error", async () => {
    const closeError = new Error("close failed");

    class MockWebSocket {
      close = jest.fn();
    }

    jest.unstable_mockModule("ws", () => ({
      default: MockWebSocket,
      WebSocket: MockWebSocket,
      WebSocketServer: class MockWebSocketServer {
        once(event: string, handler: () => void) {
          if (event === "listening") {
            queueMicrotask(handler);
          }
        }
        on() {}
        close(callback: (error: Error) => void) {
          callback(closeError);
        }
      },
    }));

    const { EventMeshGateway: GatewayClass } =
      await import("../EventMeshGateway.js");
    const gateway = GatewayClass.getInstance({ gatewayPort: 32002 });
    await gateway.start();

    await expect(gateway.stop()).rejects.toThrow("close failed");
  });
});
