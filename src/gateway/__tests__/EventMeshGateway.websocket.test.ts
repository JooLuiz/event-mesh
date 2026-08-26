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
  createValidDistributedRawMessage,
  getRejectedWebSocketStatus,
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

  it(
    "authenticates the upgrade and delivers its credential to subscribers",
    async () => {
      const gatewayPort = allocateGatewayPort();
      const credential = { userId: "user-1", roles: ["customer"] };
      const authenticateConnection = jest.fn(({ url }) => {
        expect(url.searchParams.get("ticket")).toBe("one-time-ticket");
        return credential;
      });
      const subscriber = jest.fn();
      const gateway = EventMeshGateway.getInstance({
        gatewayPort,
        authenticateConnection,
      });
      gateway.subscribe("orders.created", "orderCreated", subscriber);
      await gateway.start();

      const client = await connectWebSocketClient(
        gatewayPort,
        "/?ticket=one-time-ticket",
      );
      client.send(createValidDistributedRawMessage());
      await waitForMicrotask();

      expect(authenticateConnection).toHaveBeenCalledTimes(1);
      expect(subscriber).toHaveBeenCalledWith(
        expect.objectContaining({ credential }),
      );
      client.close();
    },
    10_000,
  );

  it("rejects unauthenticated upgrades before clients connect", async () => {
    const gatewayPort = allocateGatewayPort();
    const onClientConnect = jest.fn();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      onClientConnect,
      authenticateConnection: () => null,
    });
    await gateway.start();

    await expect(
      getRejectedWebSocketStatus(gatewayPort, "/?ticket=invalid"),
    ).resolves.toBe(401);
    expect(onClientConnect).not.toHaveBeenCalled();
  });

  it("rejects an upgrade when authentication returns an invalid credential", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      authenticateConnection: () =>
        [] as unknown as Record<string, unknown>,
    });
    await gateway.start();

    await expect(getRejectedWebSocketStatus(gatewayPort)).resolves.toBe(401);
  });

  it("rejects an upgrade when the authenticator throws", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      authenticateConnection: async () => {
        throw new Error("ticket validation failed");
      },
    });
    await gateway.start();

    await expect(getRejectedWebSocketStatus(gatewayPort)).resolves.toBe(401);
  });

  it("blocks unauthorized messages before peer rebroadcast and subscribers", async () => {
    const gatewayPort = allocateGatewayPort();
    const authorizeMessage = jest.fn(() => false);
    const subscriber = jest.fn();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      peerRebroadcastPolicy: "always",
      authorizeMessage,
    });
    gateway.subscribe("orders.created", "orderCreated", subscriber);
    await gateway.start();

    const sourceClient = await connectWebSocketClient(gatewayPort);
    const peerClient = await connectWebSocketClient(gatewayPort);
    const peerMessage = jest.fn();
    peerClient.on("message", peerMessage);

    sourceClient.send(createValidDistributedRawMessage());
    await waitForMicrotask();

    expect(authorizeMessage).toHaveBeenCalledTimes(1);
    expect(subscriber).not.toHaveBeenCalled();
    expect(peerMessage).not.toHaveBeenCalled();
    sourceClient.close();
    peerClient.close();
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

  it("sends a reply only to the client that sent the request and preserves its traceId", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      assignMessageTraceId: false,
    });
    await gateway.start();

    const firstClient = await connectWebSocketClient(gatewayPort);
    const secondClient = await connectWebSocketClient(gatewayPort);
    const firstClientMessages: Record<string, unknown>[] = [];
    const secondClientMessages: Record<string, unknown>[] = [];

    firstClient.on("message", (rawMessage) => {
      firstClientMessages.push(
        JSON.parse(rawMessage.toString()) as Record<string, unknown>,
      );
    });
    secondClient.on("message", (rawMessage) => {
      secondClientMessages.push(
        JSON.parse(rawMessage.toString()) as Record<string, unknown>,
      );
    });

    gateway.subscribe("exports", "requested", (incomingMessage) => {
      gateway.reply(incomingMessage, {
        topic: "exports",
        event: "completed",
        payload: { requestId: "exp-123", status: "completed" },
      });
    });

    firstClient.send(
      createValidDistributedRawMessage({
        topic: "exports",
        event: "requested",
        payload: { requestId: "exp-123" },
        traceId: "request-trace",
      }),
    );
    await waitForMicrotask(100);

    expect(firstClientMessages).toHaveLength(1);
    expect(firstClientMessages[0]).toEqual(
      expect.objectContaining({
        topic: "exports",
        event: "completed",
        payload: { requestId: "exp-123", status: "completed" },
        origin: "gateway",
        traceId: "request-trace",
      }),
    );
    expect(secondClientMessages).toHaveLength(0);

    firstClient.close();
    secondClient.close();
  });

  it("uses an explicit reply traceId instead of inheriting the request traceId", async () => {
    const gatewayPort = allocateGatewayPort();
    const gateway = EventMeshGateway.getInstance({
      gatewayPort,
      assignMessageTraceId: false,
    });
    await gateway.start();

    const client = await connectWebSocketClient(gatewayPort);
    const receivedMessages: Record<string, unknown>[] = [];

    client.on("message", (rawMessage) => {
      receivedMessages.push(
        JSON.parse(rawMessage.toString()) as Record<string, unknown>,
      );
    });

    gateway.subscribe("exports", "requested", (incomingMessage) => {
      gateway.reply(incomingMessage, {
        topic: "exports",
        event: "completed",
        payload: { requestId: "exp-123", status: "completed" },
        traceId: "reply-trace",
      });
    });

    client.send(
      createValidDistributedRawMessage({
        topic: "exports",
        event: "requested",
        payload: { requestId: "exp-123" },
        traceId: "request-trace",
      }),
    );
    await waitForMicrotask(100);

    expect(receivedMessages).toHaveLength(1);
    expect(receivedMessages[0]).toEqual(
      expect.objectContaining({
        traceId: "reply-trace",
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
    jest.unstable_unmockModule("node:http");
    await resetGatewaySingleton();
  });

  it("rejects start on non-EADDRINUSE server errors", async () => {
    const genericError = new Error("server failed") as NodeJS.ErrnoException;
    genericError.code = "EACCES";

    class MockWebSocket {}

    jest.unstable_mockModule("node:http", () => ({
      createServer: () => ({
        once(event: string, handler: (error: Error) => void) {
          if (event === "error") {
            queueMicrotask(() => handler(genericError));
          }
        },
        on: jest.fn(),
        listen: jest.fn(),
      }),
    }));
    jest.unstable_mockModule("ws", () => ({
      default: MockWebSocket,
      WebSocket: MockWebSocket,
      WebSocketServer: class MockWebSocketServer {},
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

    jest.unstable_mockModule("node:http", () => ({
      createServer: () => ({
        once(event: string, handler: () => void) {
          if (event === "listening") {
            queueMicrotask(handler);
          }
        },
        on: jest.fn(),
        listen: jest.fn(),
        close: jest.fn(),
      }),
    }));
    jest.unstable_mockModule("ws", () => ({
      default: MockWebSocket,
      WebSocket: MockWebSocket,
      WebSocketServer: class MockWebSocketServer {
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
