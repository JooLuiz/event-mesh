import { jest } from "@jest/globals";
import { PendingMessageQueue } from "../pendingMessageQueue.js";
import type { EventMeshMessage } from "../../../typing/types.js";

const WEBSOCKET_CONNECTING = 0;
const WEBSOCKET_OPEN = 1;
const WEBSOCKET_CLOSED = 3;

type MockWebSocketInstance = {
  url: string;
  readyState: number;
  send: ReturnType<typeof jest.fn>;
  close: ReturnType<typeof jest.fn>;
  onopen: (() => void) | null;
  onmessage: ((messageEvent: MessageEvent) => void) | null;
  onerror: (() => void) | null;
  onclose: (() => void) | null;
};

let createdWebSockets: MockWebSocketInstance[] = [];

class MockWebSocket {
  static CONNECTING = WEBSOCKET_CONNECTING;
  static OPEN = WEBSOCKET_OPEN;
  static CLOSING = 2;
  static CLOSED = WEBSOCKET_CLOSED;

  url: string;
  readyState = WEBSOCKET_CONNECTING;
  send = jest.fn();
  close = jest.fn(() => {
    this.readyState = WEBSOCKET_CLOSED;
    this.onclose?.();
  });
  onopen: (() => void) | null = null;
  onmessage: ((messageEvent: MessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: (() => void) | null = null;

  constructor(url: string) {
    this.url = url;
    createdWebSockets.push(this);
  }
}

function resetCreatedWebSockets(): void {
  createdWebSockets = [];
}

function installMockWebSocket(): typeof WebSocket {
  const originalWebSocket = globalThis.WebSocket;
  globalThis.WebSocket = MockWebSocket as unknown as typeof WebSocket;
  return originalWebSocket;
}

function createTestMessage(
  overrides: Partial<EventMeshMessage> = {},
): EventMeshMessage {
  return {
    scope: "local",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

function createClientOptions(onMessage = jest.fn()) {
  return {
    gatewayUrl: "ws://localhost",
    gatewayPort: 3002,
    reconnectInitialDelayMs: 100,
    reconnectMaxDelayMs: 500,
    pendingMessages: new PendingMessageQueue<EventMeshMessage>({
      maxSize: 10,
      overflowPolicy: "dropOldest",
    }),
    onMessage,
  };
}

function getLatestWebSocket(): MockWebSocketInstance {
  const latestWebSocket = createdWebSockets.at(-1);
  if (!latestWebSocket) {
    throw new Error("Expected a WebSocket instance to be created");
  }
  return latestWebSocket;
}

function openWebSocket(webSocketInstance: MockWebSocketInstance): void {
  webSocketInstance.readyState = WEBSOCKET_OPEN;
  webSocketInstance.onopen?.();
}

function getCreatedWebSocketCount(): number {
  return createdWebSockets.length;
}

export {
  createClientOptions,
  createTestMessage,
  getCreatedWebSocketCount,
  getLatestWebSocket,
  installMockWebSocket,
  openWebSocket,
  resetCreatedWebSockets,
};
export type { MockWebSocketInstance };
