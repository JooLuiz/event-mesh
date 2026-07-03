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
}

export type EventMeshScope = "local" | "distributed";
export type EventMeshPayload = Record<string, unknown>;

export interface EventMeshMessage extends BaseMessage {
  scope: EventMeshScope;
  payload: EventMeshPayload;
}
