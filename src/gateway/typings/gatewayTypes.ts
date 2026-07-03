import { WebSocket, type RawData } from "ws";
import type {
  EventMeshBaseConfig,
  EventMeshMessage,
  EventMeshPayload,
  GenericSubscribers,
} from "../../typing/types.js";

export interface EventMeshGatewayConfig extends EventMeshBaseConfig {
  onClientConnect?: (clientId: string) => void;
  onClientDisconnect?: (clientId: string) => void;
  onMessageError?: (clientId: string, errorMessage: string) => void;
}

export type GatewayIncomingMessage = Omit<EventMeshMessage, "scope">;
export type GatewaySubscriberCallback = (
  message: GatewayIncomingMessage & { clientId: string },
) => void;

export interface GatewayPublishInput {
  topic: string;
  event: string;
  payload: EventMeshPayload;
  targetClientId?: string;
}

export interface HandleIncomingMessageInput {
  clientId: string;
  clientSocket: WebSocket;
  rawMessage: RawData;
  connectedClients: Map<string, WebSocket>;
  subscribers: GenericSubscribers<GatewaySubscriberCallback>;
  handleMessageError: (errorMessage: string) => void;
}
