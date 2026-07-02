export interface EventMeshBaseConfig {
  gatewayUrl?: string;
  gatewayPort?: number;
  reconnectInitialDelayMs?: number;
  reconnectMaxDelayMs?: number;
}

export type EventMeshScope = "local" | "distributed";
export type EventMeshPayload = Record<string, unknown>;

export interface EventMeshMessage extends BaseMessage {
  scope: EventMeshScope;
  payload: EventMeshPayload;
}
