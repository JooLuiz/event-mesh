import { jest } from "@jest/globals";
import WebSocket from "ws";
import type { EventMeshMessage } from "../../../typing/types.js";
import type {
  GatewayIncomingMessageWithClientId,
  GatewaySubscriberCallback,
  HandleIncomingMessageInput,
  PeerRebroadcastPolicy,
} from "../../typings/gatewayTypes.js";

function createMockSocket(readyState = WebSocket.OPEN): WebSocket {
  return {
    readyState,
    OPEN: WebSocket.OPEN,
    send: jest.fn(),
  } as unknown as WebSocket;
}

function createValidGatewayMessage(
  overrides: Partial<EventMeshMessage> = {},
): EventMeshMessage {
  return {
    scope: "distributed",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

function createValidGatewayRawMessage(
  overrides: Partial<EventMeshMessage> = {},
): Buffer {
  return Buffer.from(JSON.stringify(createValidGatewayMessage(overrides)));
}

function createHandleIncomingMessageInput(
  overrides: Partial<HandleIncomingMessageInput> = {},
): HandleIncomingMessageInput {
  const originSocket = createMockSocket();
  const connectedClients = new Map<string, WebSocket>([
    ["client-a", originSocket],
  ]);

  return {
    clientId: "client-a",
    clientSocket: originSocket,
    rawMessage: createValidGatewayRawMessage(),
    connectedClients,
    subscribers: new Map(),
    handleMessageError: jest.fn(),
    handleSubscriberError: jest.fn(),
    peerRebroadcastPolicy: "never" as PeerRebroadcastPolicy,
    ...overrides,
  };
}

function createGatewayIncomingMessage(
  overrides: Partial<GatewayIncomingMessageWithClientId> = {},
): GatewayIncomingMessageWithClientId {
  return {
    clientId: "client-a",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

export {
  createGatewayIncomingMessage,
  createHandleIncomingMessageInput,
  createMockSocket,
  createValidGatewayMessage,
  createValidGatewayRawMessage,
};
