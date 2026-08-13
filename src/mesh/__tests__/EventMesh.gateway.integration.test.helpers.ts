import WebSocket from "ws";
import type { EventMesh } from "../EventMesh.js";
import type { MeshWebSocketClient } from "../utils/meshWebSocketClient.js";

const WEBSOCKET_CONNECTING = 0;
const WEBSOCKET_OPEN = 1;
const WEBSOCKET_CLOSING = 2;
const WEBSOCKET_CLOSED = 3;
const MESH_CONNECTION_TIMEOUT_MS = 2000;
const MESH_CONNECTION_POLL_MS = 25;

type BridgedWebSocketInstance = {
  url: string;
  readyState: number;
  send: (data: string) => void;
  close: () => void;
  onopen: (() => void) | null;
  onmessage: ((messageEvent: MessageEvent) => void) | null;
  onerror: (() => void) | null;
  onclose: (() => void) | null;
};

let createdBridgedWebSockets: BridgedWebSocketInstance[] = [];
let originalWebSocket: typeof WebSocket | undefined;

class BridgedWebSocket implements BridgedWebSocketInstance {
  static CONNECTING = WEBSOCKET_CONNECTING;
  static OPEN = WEBSOCKET_OPEN;
  static CLOSING = WEBSOCKET_CLOSING;
  static CLOSED = WEBSOCKET_CLOSED;

  url: string;
  readyState = WEBSOCKET_CONNECTING;
  onopen: (() => void) | null = null;
  onmessage: ((messageEvent: MessageEvent) => void) | null = null;
  onerror: (() => void) | null = null;
  onclose: (() => void) | null = null;

  private readonly underlyingSocket: WebSocket;

  constructor(url: string) {
    this.url = url;
    this.underlyingSocket = new WebSocket(url);
    createdBridgedWebSockets.push(this);

    this.underlyingSocket.on("open", () => {
      this.readyState = WEBSOCKET_OPEN;
      this.onopen?.();
    });

    this.underlyingSocket.on("message", (rawData) => {
      const messageData =
        typeof rawData === "string" ? rawData : rawData.toString("utf-8");
      this.onmessage?.({ data: messageData } as MessageEvent);
    });

    this.underlyingSocket.on("error", () => {
      this.onerror?.();
    });

    this.underlyingSocket.on("close", () => {
      this.readyState = WEBSOCKET_CLOSED;
      this.onclose?.();
    });
  }

  send(data: string): void {
    this.underlyingSocket.send(data);
  }

  close(): void {
    this.underlyingSocket.close();
  }
}

interface EventMeshGatewayIntegrationAccess {
  webSocketClient: MeshWebSocketClient | null;
}

function resetCreatedBridgedWebSockets(): void {
  createdBridgedWebSockets = [];
}

function installBridgedWebSocket(): void {
  resetCreatedBridgedWebSockets();
  originalWebSocket = globalThis.WebSocket;
  globalThis.WebSocket = BridgedWebSocket as unknown as typeof WebSocket;
}

function restoreBridgedWebSocket(): void {
  if (originalWebSocket) {
    globalThis.WebSocket = originalWebSocket;
    originalWebSocket = undefined;
  }
  resetCreatedBridgedWebSockets();
}

function getLatestBridgedWebSocket(): BridgedWebSocketInstance {
  const latestWebSocket = createdBridgedWebSockets.at(-1);
  if (!latestWebSocket) {
    throw new Error("Expected a bridged WebSocket instance to be created");
  }
  return latestWebSocket;
}

function getEventMeshIntegrationAccess(
  mesh: EventMesh,
): EventMeshGatewayIntegrationAccess {
  return mesh as unknown as EventMeshGatewayIntegrationAccess;
}

async function waitForMeshWebSocketOpen(mesh: EventMesh): Promise<void> {
  const startedAt = Date.now();

  while (Date.now() - startedAt < MESH_CONNECTION_TIMEOUT_MS) {
    const webSocketClient =
      getEventMeshIntegrationAccess(mesh).webSocketClient;
    if (webSocketClient?.isOpen()) {
      return;
    }

    await new Promise((resolve) => setTimeout(resolve, MESH_CONNECTION_POLL_MS));
  }

  throw new Error("Timed out waiting for EventMesh WebSocket connection");
}

export {
  getEventMeshIntegrationAccess,
  getLatestBridgedWebSocket,
  installBridgedWebSocket,
  restoreBridgedWebSocket,
  waitForMeshWebSocketOpen,
};
export type { BridgedWebSocketInstance, EventMeshGatewayIntegrationAccess };
