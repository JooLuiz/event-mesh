import { WebSocket, type RawData } from "ws";
import type {
  EventMeshBaseConfig,
  EventMeshMessage,
  EventMeshPayload,
  GenericSubscribers,
  MessageOrigin,
} from "../../typing/types.js";
import type { EventMeshGateway } from "../EventMeshGateway.js";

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
export type GatewayIncomingMessageWithClientId = GatewayIncomingMessage & {
  clientId: string;
};
export type GatewaySubscriberCallback = (
  message: GatewayIncomingMessageWithClientId,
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

export type AdapterErrorPhase =
  | "start"
  | "stop"
  | "gatewayToBroker"
  | "brokerToGateway";

export interface AdapterErrorContext {
  phase: AdapterErrorPhase;
  error: unknown;
}

export interface BaseGatewayBrokerAdapterOptions {
  bridgeSource: string;
  gatewayConfig?: EventMeshGatewayConfig;
  gatewayInstance?: EventMeshGateway;
  ownsGatewayLifecycle?: boolean;
  gatewayTopicPattern?: string;
  gatewayEventPattern?: string;
  onError: (context: AdapterErrorContext) => void;
}

export interface BrokerMessageEnvelope {
  topic: string;
  event: string;
  payload: Record<string, unknown>;
  timestamp: number;
  broadcastToPeers: boolean;
  origin: MessageOrigin;
  sourceClientId?: string;
  targetClientId?: string;
  bridgeSource: string;
  traceId?: string;
}
