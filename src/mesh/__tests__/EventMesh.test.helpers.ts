import type { EventMesh } from "../EventMesh.js";
import type { MeshWebSocketClient } from "../utils/meshWebSocketClient.js";
import type { EventMeshMessage } from "../../typing/types.js";
import { createTestMessage } from "../utils/__tests__/meshWebSocketClient.test.helpers.js";
import {
  installMockWebSocket,
  resetCreatedWebSockets,
} from "../utils/__tests__/meshWebSocketClient.test.helpers.js";

interface EventMeshTestAccess {
  webSocketClient: MeshWebSocketClient | null;
  triggerMessageToSocket: (message: EventMeshMessage) => void;
}

let originalWebSocket: typeof WebSocket | undefined;

function createValidIncomingRawMessage(
  overrides: Partial<EventMeshMessage> = {},
): string {
  const message: EventMeshMessage = {
    scope: "distributed",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "gateway",
    ...overrides,
  };

  return JSON.stringify(message);
}

function getEventMeshInternals(mesh: EventMesh): EventMeshTestAccess {
  return mesh as unknown as EventMeshTestAccess;
}

function setupMockWebSocket(): void {
  resetCreatedWebSockets();
  originalWebSocket = installMockWebSocket();
}

function teardownMockWebSocket(): void {
  if (originalWebSocket) {
    globalThis.WebSocket = originalWebSocket;
    originalWebSocket = undefined;
  }
}

const TEST_TRACE_ID_FACTORY = (): string => "test-trace-id";

export {
  createTestMessage,
  createValidIncomingRawMessage,
  getEventMeshInternals,
  setupMockWebSocket,
  teardownMockWebSocket,
  TEST_TRACE_ID_FACTORY,
};
export type { EventMeshTestAccess };
