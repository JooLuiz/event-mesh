export interface EventMeshConfig {
  gatewayUrl?: string;
  gatewayPort?: number;
  reconnectInitialDelayMs?: number;
  reconnectMaxDelayMs?: number;
  enableWebSocket?: boolean;
}

export type EventMeshScope = "local" | "distributed";
export type EventMeshPayload = Record<string, unknown>;

export interface EventMeshMessage {
  scope: EventMeshScope;
  topic: string;
  event: string;
  payload: EventMeshPayload;
}

export type EventMeshCallback = (message: EventMeshMessage) => void;
