import WebSocket from "ws";
import { EventMeshGateway } from "../EventMeshGateway.js";
import type { EventMeshMessage } from "../../typing/types.js";

async function resetGatewaySingleton(): Promise<void> {
  try {
    await EventMeshGateway.getInstance().stop();
  } catch {
    // Gateway may already be stopped or failed to close.
  }

  (
    EventMeshGateway as unknown as { instance: EventMeshGateway | null }
  ).instance = null;
}

function allocateGatewayPort(): number {
  return 31000 + Math.floor(Math.random() * 1000);
}

function createValidDistributedRawMessage(
  overrides: Partial<EventMeshMessage> = {},
): string {
  const message: EventMeshMessage = {
    scope: "distributed",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };

  return JSON.stringify(message);
}

async function connectWebSocketClient(port: number): Promise<WebSocket> {
  const client = new WebSocket(`ws://localhost:${port}`);

  await new Promise<void>((resolve, reject) => {
    client.once("open", resolve);
    client.once("error", reject);
  });

  return client;
}

function waitForMicrotask(milliseconds = 50): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

export {
  allocateGatewayPort,
  connectWebSocketClient,
  createValidDistributedRawMessage,
  resetGatewaySingleton,
  waitForMicrotask,
};
