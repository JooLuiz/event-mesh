import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { PendingMessageQueue } from "../pendingMessageQueue.js";
import { MeshWebSocketClient } from "../meshWebSocketClient.js";
import type { EventMeshMessage } from "../../../typing/types.js";
import {
  INVALID_WHENCONNECTED_TIMEOUT,
  MESH_DID_NOT_CONNECT,
  SOCKET_ALREADY_CLOSED,
  SOCKET_CLOSED_BEFORE_CONNECTING,
} from "../../constants/mesh.constants.js";
import {
  createClientOptions,
  createTestMessage,
  getCreatedWebSocketCount,
  getLatestWebSocket,
  installMockWebSocket,
  openWebSocket,
  resetCreatedWebSockets,
} from "./meshWebSocketClient.test.helpers.js";

describe("MeshWebSocketClient", () => {
  let originalWebSocket: typeof WebSocket;

  beforeEach(() => {
    resetCreatedWebSockets();
    originalWebSocket = installMockWebSocket();
  });

  afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
    globalThis.WebSocket = originalWebSocket;
  });

  it("connect creates a websocket with the configured gateway url", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();

    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });

  it("adds a URL-encoded ticket from the connection ticket provider", async () => {
    const getConnectionTicket = jest.fn(async () => "ticket with spaces&symbols");
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      getConnectionTicket,
    });

    client.connect();
    await Promise.resolve();

    expect(getConnectionTicket).toHaveBeenCalledTimes(1);
    expect(getLatestWebSocket().url).toBe(
      "ws://localhost:3002/?ticket=ticket+with+spaces%26symbols",
    );
  });

  it("gets a fresh ticket when reconnecting after an unexpected close", async () => {
    jest.useFakeTimers();
    const getConnectionTicket = jest
      .fn<() => Promise<string>>()
      .mockResolvedValueOnce("first-ticket")
      .mockResolvedValueOnce("second-ticket");
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      getConnectionTicket,
    });

    client.connect();
    await Promise.resolve();
    openWebSocket(getLatestWebSocket());
    getLatestWebSocket().onclose?.();
    jest.advanceTimersByTime(100);
    await Promise.resolve();

    expect(getConnectionTicket).toHaveBeenCalledTimes(2);
    expect(getLatestWebSocket().url).toBe(
      "ws://localhost:3002/?ticket=second-ticket",
    );
  });

  it("retries when the ticket provider rejects without opening a socket", async () => {
    jest.useFakeTimers();
    const getConnectionTicket = jest
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(new Error("ticket endpoint unavailable"))
      .mockResolvedValueOnce("recovered-ticket");
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      getConnectionTicket,
    });

    client.connect();
    await Promise.resolve();
    await Promise.resolve();

    expect(getCreatedWebSocketCount()).toBe(0);

    jest.advanceTimersByTime(100);
    await Promise.resolve();

    expect(getLatestWebSocket().url).toBe(
      "ws://localhost:3002/?ticket=recovered-ticket",
    );
  });

  it("connect returns early when a websocket instance already exists", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    client.connect();

    expect(getCreatedWebSocketCount()).toBe(1);
  });

  it("connect returns early when the client was closed manually", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    client.close();
    client.connect();

    expect(getCreatedWebSocketCount()).toBe(1);
  });

  it("connect returns early when the socket is already open", () => {
    const client = new MeshWebSocketClient(createClientOptions());
    const isOpenSpy = jest.spyOn(client, "isOpen").mockReturnValue(true);
    const isConnectingSpy = jest.spyOn(client, "isConnecting");

    client.connect();

    expect(() => getLatestWebSocket()).toThrow();
    isOpenSpy.mockRestore();
    isConnectingSpy.mockRestore();
  });

  it("connect returns early when the socket is already connecting", () => {
    const client = new MeshWebSocketClient(createClientOptions());
    jest.spyOn(client, "isOpen").mockReturnValue(false);
    jest.spyOn(client, "isConnecting").mockReturnValue(true);

    client.connect();

    expect(() => getLatestWebSocket()).toThrow();
  });

  it("send transmits immediately when the websocket is open", () => {
    const client = new MeshWebSocketClient(createClientOptions());
    const message = createTestMessage();

    client.connect();
    openWebSocket(getLatestWebSocket());
    client.send(message);

    expect(getLatestWebSocket().send).toHaveBeenCalledWith(JSON.stringify(message));
  });

  it("send enqueues the message and connects when the websocket is not open", () => {
    const pendingMessages = new PendingMessageQueue<EventMeshMessage>({
      maxSize: 10,
      overflowPolicy: "dropOldest",
    });
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      pendingMessages,
    });

    client.send(createTestMessage());

    expect(pendingMessages.size).toBe(1);
    expect(getLatestWebSocket().url).toBe("ws://localhost:3002");
  });

  it("flushes pending messages when the websocket opens", () => {
    const pendingMessages = new PendingMessageQueue<EventMeshMessage>({
      maxSize: 10,
      overflowPolicy: "dropOldest",
    });
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      pendingMessages,
    });
    const firstMessage = createTestMessage({ topic: "first" });
    const secondMessage = createTestMessage({ topic: "second" });

    client.send(firstMessage);
    client.send(secondMessage);
    openWebSocket(getLatestWebSocket());

    expect(getLatestWebSocket().send).toHaveBeenCalledTimes(2);
    expect(pendingMessages.size).toBe(0);
  });

  it("forwards incoming websocket messages to onMessage", () => {
    const onMessage = jest.fn();
    const client = new MeshWebSocketClient(createClientOptions(onMessage));

    client.connect();
    getLatestWebSocket().onmessage?.({ data: "incoming-payload" } as MessageEvent);

    expect(onMessage).toHaveBeenCalledWith("incoming-payload");
  });

  it("closes an open websocket when an error occurs", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());
    getLatestWebSocket().onerror?.();

    expect(getLatestWebSocket().close).toHaveBeenCalledTimes(1);
  });

  it("does not close the websocket on error while it is still connecting", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    getLatestWebSocket().onerror?.();

    expect(getLatestWebSocket().close).not.toHaveBeenCalled();
  });

  it("schedules reconnect after the websocket closes unexpectedly", () => {
    jest.useFakeTimers();
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());
    getLatestWebSocket().onclose?.();
    jest.advanceTimersByTime(100);

    expect(getCreatedWebSocketCount()).toBe(2);
  });

  it("does not schedule reconnect when the client was closed manually", () => {
    jest.useFakeTimers();
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());
    client.close();
    getLatestWebSocket().onclose?.();
    jest.advanceTimersByTime(500);

    expect(getCreatedWebSocketCount()).toBe(1);
  });

  it("does not schedule a second reconnect while one is already pending", () => {
    jest.useFakeTimers();
    const setTimeoutSpy = jest.spyOn(globalThis, "setTimeout");
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());
    getLatestWebSocket().onclose?.();
    getLatestWebSocket().onclose?.();

    const reconnectTimeouts = setTimeoutSpy.mock.calls.filter(
      ([, delay]) => delay === 100,
    );
    expect(reconnectTimeouts).toHaveLength(1);
    setTimeoutSpy.mockRestore();
  });

  it("caps reconnect delay at reconnectMaxDelayMs", () => {
    jest.useFakeTimers();
    const setTimeoutSpy = jest.spyOn(globalThis, "setTimeout");
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      reconnectInitialDelayMs: 200,
      reconnectMaxDelayMs: 500,
    });

    const triggerUnexpectedClose = (): void => {
      getLatestWebSocket().onclose?.();
      jest.runOnlyPendingTimers();
    };

    client.connect();
    triggerUnexpectedClose();
    triggerUnexpectedClose();
    triggerUnexpectedClose();

    expect(setTimeoutSpy.mock.calls.map(([, delay]) => delay)).toEqual([
      200, 400, 500,
    ]);
    setTimeoutSpy.mockRestore();
  });

  it("close clears reconnect timers and pending messages after an unexpected disconnect", () => {
    jest.useFakeTimers();
    const clearTimeoutSpy = jest.spyOn(globalThis, "clearTimeout");
    const pendingMessages = new PendingMessageQueue<EventMeshMessage>({
      maxSize: 10,
      overflowPolicy: "dropOldest",
    });
    const client = new MeshWebSocketClient({
      ...createClientOptions(),
      pendingMessages,
    });

    client.send(createTestMessage());
    openWebSocket(getLatestWebSocket());
    getLatestWebSocket().onclose?.();
    client.close();

    expect(clearTimeoutSpy).toHaveBeenCalled();
    expect(pendingMessages.size).toBe(0);
    clearTimeoutSpy.mockRestore();
  });

  it("close closes an open websocket", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());
    client.close();

    expect(getLatestWebSocket().close).toHaveBeenCalledTimes(1);
  });

  it("reports open and connecting states from the underlying websocket", () => {
    const client = new MeshWebSocketClient(createClientOptions());

    expect(client.isOpen()).toBe(false);
    expect(client.isConnecting()).toBe(false);

    client.connect();
    expect(client.isConnecting()).toBe(true);

    openWebSocket(getLatestWebSocket());
    expect(client.isOpen()).toBe(true);
  });

  it("does not flush pending messages when the websocket is not open", () => {
    type ClientInternals = { handleOpen: () => void };
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    (client as unknown as ClientInternals).handleOpen();

    expect(getLatestWebSocket().send).not.toHaveBeenCalled();
  });

  it("resolves whenConnected immediately when the websocket is already open", async () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.connect();
    openWebSocket(getLatestWebSocket());

    await expect(client.whenConnected()).resolves.toBeUndefined();
  });

  it("keeps whenConnected pending while connecting and resolves it when the socket opens", async () => {
    const client = new MeshWebSocketClient(createClientOptions());
    const connectionStates: string[] = [];

    const connectionPromise = client
      .whenConnected()
      .then(() => {
        connectionStates.push("resolved");
      })
      .catch(() => {
        connectionStates.push("rejected");
      });

    await Promise.resolve();
    expect(connectionStates).toEqual([]);

    openWebSocket(getLatestWebSocket());
    await connectionPromise;

    expect(connectionStates).toEqual(["resolved"]);
  });

  it("resolves all pending whenConnected calls when the socket opens", async () => {
    const client = new MeshWebSocketClient(createClientOptions());
    const firstWait = client.whenConnected();
    const secondWait = client.whenConnected();

    openWebSocket(getLatestWebSocket());

    await expect(firstWait).resolves.toBeUndefined();
    await expect(secondWait).resolves.toBeUndefined();
  });

  it("rejects whenConnected after the configured timeout", async () => {
    jest.useFakeTimers();
    const client = new MeshWebSocketClient(createClientOptions());
    const timeoutMs = 25;
    const connectionPromise = client.whenConnected({ timeoutMs });
    const rejectionAssertion = expect(connectionPromise).rejects.toThrow(
      MESH_DID_NOT_CONNECT(timeoutMs),
    );

    jest.advanceTimersByTime(timeoutMs);

    await rejectionAssertion;
  });

  it.each([
    { timeoutMs: 0 },
    { timeoutMs: -1 },
    { timeoutMs: Number.POSITIVE_INFINITY },
    { timeoutMs: Number.NaN },
  ])(
    "throws synchronously when timeoutMs is invalid ($timeoutMs)",
    ({ timeoutMs }) => {
      const client = new MeshWebSocketClient(createClientOptions());

      expect(() => client.whenConnected({ timeoutMs })).toThrow(
        INVALID_WHENCONNECTED_TIMEOUT,
      );
    },
  );

  it("rejects a pending whenConnected call when the client is closed manually", async () => {
    const client = new MeshWebSocketClient(createClientOptions());
    const connectionPromise = client.whenConnected();
    const rejectionAssertion = expect(connectionPromise).rejects.toThrow(
      SOCKET_CLOSED_BEFORE_CONNECTING,
    );

    client.close();

    await rejectionAssertion;
  });

  it("rejects whenConnected when the client was already closed", async () => {
    const client = new MeshWebSocketClient(createClientOptions());

    client.close();

    await expect(client.whenConnected()).rejects.toThrow(SOCKET_ALREADY_CLOSED);
  });

  it("keeps a pending whenConnected call alive across a transient disconnect and resolves after reconnect", async () => {
    jest.useFakeTimers();
    const client = new MeshWebSocketClient(createClientOptions());
    const connectionPromise = client.whenConnected({ timeoutMs: 1_000 });

    getLatestWebSocket().onclose?.();
    jest.advanceTimersByTime(100);
    openWebSocket(getLatestWebSocket());

    await expect(connectionPromise).resolves.toBeUndefined();
  });

  it("does not resolve a timed-out whenConnected call when the socket opens later", async () => {
    jest.useFakeTimers();
    const client = new MeshWebSocketClient(createClientOptions());
    const timeoutMs = 25;
    const connectionPromise = client.whenConnected({ timeoutMs });
    const rejectionAssertion = expect(connectionPromise).rejects.toThrow(
      MESH_DID_NOT_CONNECT(timeoutMs),
    );

    jest.advanceTimersByTime(timeoutMs);
    await rejectionAssertion;

    openWebSocket(getLatestWebSocket());

    await expect(connectionPromise).rejects.toThrow(
      MESH_DID_NOT_CONNECT(timeoutMs),
    );
  });

  it("stops flushing pending messages when dequeue returns undefined", async () => {
    jest.resetModules();

    let pendingSize = 1;

    class MockPendingMessageQueue {
      get size(): number {
        return pendingSize;
      }

      enqueue = jest.fn(() => {
        pendingSize = 1;
        return true;
      });

      dequeue = jest.fn(() => {
        pendingSize = 0;
        return undefined;
      });

      clear = jest.fn(() => {
        pendingSize = 0;
      });
    }

    jest.unstable_mockModule("../pendingMessageQueue.js", () => ({
      PendingMessageQueue: MockPendingMessageQueue,
    }));

    const { MeshWebSocketClient: MockedMeshWebSocketClient } =
      await import("../meshWebSocketClient.js");
    const client = new MockedMeshWebSocketClient({
      ...createClientOptions(),
      pendingMessages: new MockPendingMessageQueue(),
    });

    client.connect();
    openWebSocket(getLatestWebSocket());

    expect(getLatestWebSocket().send).not.toHaveBeenCalled();
    jest.unstable_unmockModule("../pendingMessageQueue.js");
    jest.resetModules();
  });
});
