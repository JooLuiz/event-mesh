export type ValidationResponseWithTypedMessage =
  | ValidationResponseError
  | ValidationResponseSuccessWithTypedMessage;

export type ValidationResponse =
  | ValidationResponseError
  | ValidationResponseSuccess;

export interface ValidationResponseError {
  isValid: false;
  errorMessage: string;
}

export interface ValidationResponseSuccess {
  isValid: true;
}
export interface ValidationResponseSuccessWithTypedMessage extends ValidationResponseSuccess {
  typedMessage: EventMeshMessage;
}

export type GenericSubscribers<T> = Map<string, Map<string, Set<T>>>;

export interface BaseMessage {
  topic: string;
  event: string;
}

export interface EventMeshBaseConfig {
  gatewayUrl?: string;
  gatewayPort?: number;
  reconnectInitialDelayMs?: number;
  reconnectMaxDelayMs?: number;
  pendingMessagesMaxSize?: number;
  onPendingMessageDropped?: (droppedMessage: EventMeshMessage) => void;
  deliveryMode?: DeliveryMode;
  deliverySchedulerConfig?: DeliverySchedulerConfig;
}

export type MessageOrigin = "mesh" | "gateway";
export type PeerRebroadcastPolicy = "never" | "always" | "perMessage";
export type EventMeshScope = "local" | "distributed";
export type EventMeshPayload = Record<string, unknown>;

export interface PublishOptions {
  broadcastToPeers?: boolean;
}

export interface EventMeshMessage extends BaseMessage {
  scope: EventMeshScope;
  payload: EventMeshPayload;
  broadcastToPeers: boolean;
  timestamp: number;
  origin: MessageOrigin;
}

export interface TopicQueueState<
  TCallback = (message: EventMeshMessage) => void,
> {
  deliveries: PendingDeliveryMessage<TCallback>[];
  headIndex: number;
}

export type DeliveryMode = "synchronous" | "sequential" | "perTopic";

export interface DeliverySchedulerConfig {
  maxIterationsPerTick?: number;
}
export interface DeliveryScheduler<
  TCallback = (message: EventMeshMessage) => void,
> {
  scheduleDelivery(
    message: EventMeshMessage,
    matchingCallbacks: Set<TCallback>,
  ): void;
  clear(): void;
}

export interface PendingDeliveryMessage<
  TCallback = (message: EventMeshMessage) => void,
> {
  message: EventMeshMessage;
  callbacks: Set<TCallback>;
}
