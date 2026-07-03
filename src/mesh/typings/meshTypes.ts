import type {
  EventMeshBaseConfig,
  EventMeshMessage,
  GenericSubscribers,
} from "../../typing/types.js";

export interface EventMeshConfig extends EventMeshBaseConfig {
  enableWebSocket?: boolean;
}

export type EventMeshCallback = (message: EventMeshMessage) => void;

export type EventMeshSubscribers = GenericSubscribers<EventMeshCallback>;

export interface SharedConnectionProps {
  closedManually: boolean;
}

export interface ConnectProps extends SharedConnectionProps {
  websocket: WebSocket | null;
  gatewayUrl: string;
  gatewayPort: number;
  onOpen(): void;
  onMessage(messageEvent: MessageEvent): void;
  onError(): void;
  onClose(): void;
}

export interface ScheduleReconnectProps extends SharedConnectionProps {
  reconnectAttempt: number;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  reconnectInitialDelayMs: number;
  reconnectMaxDelayMs: number;
  onReconnectAttempt(reconnectDelay: number): void;
}
