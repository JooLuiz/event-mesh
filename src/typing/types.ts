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
}

export type EventMeshScope = "local" | "distributed";
export type MessageOrigin = "mesh" | "gateway";
export type EventMeshPayload = Record<string, unknown>;

export interface EventMeshMessage extends BaseMessage {
  scope: EventMeshScope;
  payload: EventMeshPayload;
  broadcastToPeers: boolean;
  timestamp: number;
  origin: MessageOrigin;
}

export interface BasePublishInput {
  topic: string;
  event: string;
  payload: EventMeshPayload;
}
