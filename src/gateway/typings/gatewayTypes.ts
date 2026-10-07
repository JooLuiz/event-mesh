import type { WebSocket, RawData } from "ws";
import type {
  BasePublishInput,
  EventMeshBaseConfig,
  EventMeshMessage,
  GenericSubscribers,
  MessageOrigin,
} from "../../typing/types.js";

export type PeerRebroadcastPolicy = "never" | "always" | "perMessage";

export interface EventMeshGatewayConfig extends EventMeshBaseConfig {
  onClientConnect?: (clientId: string) => void;
  onClientDisconnect?: (clientId: string) => void;
  onMessageError?: (clientId: string, error: unknown) => void;
  onSubscriberError?: (context: GatewaySubscriberErrorContext) => void;
  peerRebroadcastPolicy?: PeerRebroadcastPolicy;
  authenticateConnection?: AuthenticateConnection;
  authorizeMessage?: AuthorizeMessage;
}

export interface GatewaySubscriberErrorContext {
  sourceClientId: string;
  topic: string;
  event: string;
  error: unknown;
}

export type GatewayIncomingMessage = Omit<EventMeshMessage, "scope">;
export type GatewayIncomingMessageWithClientId = GatewayIncomingMessage & {
  sourceClientId: string;
  credential: GatewayCredential | null;
};

export type GatewaySubscriberCallback = (
  message: GatewayIncomingMessageWithClientId,
) => void | Promise<void>;

export interface GatewayPublishInput extends BasePublishInput {
  targetClientId?: string;
}

export type GatewayReplyInput = Omit<GatewayPublishInput, "targetClientId">;

export interface HandleIncomingMessageInput {
  sourceClientId: string;
  credential: GatewayCredential | null;
  clientSocket: WebSocket;
  rawMessage: RawData;
  connectedClients: Map<string, GatewayClientConnection>;
  subscribers: GenericSubscribers<GatewaySubscriberCallback>;
  handleMessageError: (error: unknown) => void;
  handleSubscriberError: (
    context: Omit<GatewaySubscriberErrorContext, "sourceClientId">,
  ) => void;
  peerRebroadcastPolicy: PeerRebroadcastPolicy;
  assignMessageTraceId: boolean;
  traceIdFactory: () => string;
  authorizeMessage?: AuthorizeMessage;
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

export interface GatewayBridge {
  publish(input: GatewayPublishInput): void;
  subscribe(
    topic: string,
    event: string,
    callback: GatewaySubscriberCallback,
  ): () => void;
  start(): Promise<void>;
  stop(): Promise<void>;
}

export interface BaseGatewayBrokerAdapterOptions {
  bridgeSource: string;
  gatewayConfig?: EventMeshGatewayConfig;
  gatewayInstance?: GatewayBridge;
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

export type GatewayCredential = Readonly<Record<string, unknown>>;

export interface GatewayConnectionContext {
  url: URL;
  origin?: string;
  remoteAddress?: string;
  headers: Readonly<Record<string, string | string[] | undefined>>;
}

export interface GatewayAuthorizationContext {
  clientId: string;
  credential: GatewayCredential | null;
  message: GatewayIncomingMessage;
}

export type AuthenticateConnection = (
  context: GatewayConnectionContext,
) => GatewayCredential | null | Promise<GatewayCredential | null>;

export type AuthorizeMessage = (
  context: GatewayAuthorizationContext,
) => boolean | Promise<boolean>;

export interface GatewayClientConnection {
  socket: WebSocket;
  credential: GatewayCredential | null;
}
