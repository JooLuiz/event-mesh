import type {
  BasePublishInput,
  EventMeshBaseConfig,
  EventMeshMessage,
  EventMeshScope,
  GenericSubscribers,
} from "../../typing/types.js";

export interface EventMeshConfig extends EventMeshBaseConfig {
  gatewayUrl?: string;
  enableWebSocket?: boolean;
  reconnectInitialDelayMs?: number;
  reconnectMaxDelayMs?: number;
  pendingMessagesMaxSize?: number;
  onPendingMessageDropped?: (droppedMessage: EventMeshMessage) => void;
  deliveryMode?: DeliveryMode;
  deliverySchedulerConfig?: DeliverySchedulerConfig;
  pendingMessagesOverflowPolicy?: QueueOverflowPolicy;
  getConnectionTicket?: () => string | Promise<string>;
}

export type EventMeshCallback = (message: EventMeshMessage) => void;

export type EventMeshSubscribers = GenericSubscribers<EventMeshCallback>;

export type DeliveryMode = "synchronous" | "sequential" | "perTopic";

export interface DeliverySchedulerConfig {
  maxIterationsPerTick?: number;
  localQueueMaxSize?: number;
  localQueueOverflowPolicy?: QueueOverflowPolicy;
  onLocalMessageDropped?: (droppedMessage: EventMeshMessage) => void;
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

export type QueueOverflowPolicy =
  | "dropOldest"
  | "replaceNewest"
  | "rejectIncoming";

export interface MeshPublishInput extends BasePublishInput {
  scope?: EventMeshScope;
  broadcastToPeers?: boolean;
}

export interface WhenConnectedOptions {
  timeoutMs?: number;
}
