import { WebSocket, type RawData } from "ws";
import type {
  EventMeshBaseConfig,
  EventMeshMessage,
  EventMeshPayload,
  GenericSubscribers,
} from "../../typing/types.js";

export type PeerRebroadcastPolicy = "never" | "always" | "perMessage";

export interface EventMeshGatewayConfig extends EventMeshBaseConfig {
  onClientConnect?: (clientId: string) => void;
  onClientDisconnect?: (clientId: string) => void;
  onMessageError?: (clientId: string, error: unknown) => void;
  onSubscriberError?: (context: GatewaySubscriberErrorContext) => void;
  peerRebroadcastPolicy?: PeerRebroadcastPolicy;
}

export interface GatewaySubscriberErrorContext {
  clientId: string;
  topic: string;
  event: string;
  error: unknown;
}

export type GatewayIncomingMessage = Omit<EventMeshMessage, "scope">;
export type GatewaySubscriberCallback = (
  message: GatewayIncomingMessage & { clientId: string },
) => void | Promise<void>;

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
  handleMessageError: (error: unknown) => void;
  handleSubscriberError: (
    context: Omit<GatewaySubscriberErrorContext, "clientId">,
  ) => void;
  peerRebroadcastPolicy: PeerRebroadcastPolicy;
}
