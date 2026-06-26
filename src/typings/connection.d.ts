interface SharedConnectionProps {
  closedManually: boolean;
}

interface ConnectProps extends SharedConnectionProps {
  websocket: WebSocket | null;
  gatewayUrl: string;
  gatewayPort: number;
  onOpen(): void;
  onMessage(messageEvent: MessageEvent): void;
  onError(): void;
  onClose(): void;
}

interface ScheduleReconnectProps extends SharedConnectionProps {
  reconnectAttempt: number;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  reconnectInitialDelayMs: number;
  reconnectMaxDelayMs: number;
  onReconnectAttempt(reconnectDelay: number): void;
}
