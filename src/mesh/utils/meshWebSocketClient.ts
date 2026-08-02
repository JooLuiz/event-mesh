import type { EventMeshMessage } from "../../typing/types.js";
import { PendingMessageQueue } from "./pendingMessageQueue.js";

interface MeshWebSocketClientOptions {
  gatewayUrl: string;
  gatewayPort: number;
  reconnectInitialDelayMs: number;
  reconnectMaxDelayMs: number;
  pendingMessages: PendingMessageQueue<EventMeshMessage>;
  onMessage: (rawData: string | ArrayBuffer | Blob) => void;
}

class MeshWebSocketClient {
  private readonly gatewayUrl: string;
  private readonly gatewayPort: number;
  private readonly reconnectInitialDelayMs: number;
  private readonly reconnectMaxDelayMs: number;
  private readonly pendingMessages: PendingMessageQueue<EventMeshMessage>;
  private readonly onMessage: (rawData: string | ArrayBuffer | Blob) => void;

  private websocket: WebSocket | null = null;
  private closedManually = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: MeshWebSocketClientOptions) {
    this.gatewayUrl = options.gatewayUrl;
    this.gatewayPort = options.gatewayPort;
    this.reconnectInitialDelayMs = options.reconnectInitialDelayMs;
    this.reconnectMaxDelayMs = options.reconnectMaxDelayMs;
    this.pendingMessages = options.pendingMessages;
    this.onMessage = options.onMessage;
  }

  public connect = (): void => {
    if (this.closedManually || this.websocket) {
      return;
    }

    if (this.isOpen() || this.isConnecting()) {
      return;
    }

    const websocket = new WebSocket(`${this.gatewayUrl}:${this.gatewayPort}`);

    websocket.onopen = () => {
      this.handleOpen();
    };

    websocket.onmessage = (messageEvent: MessageEvent) => {
      this.handleMessage(messageEvent);
    };

    websocket.onerror = () => {
      this.handleError();
    };

    websocket.onclose = () => {
      this.handleClose();
    };

    this.websocket = websocket;
  };

  public send = (message: EventMeshMessage): void => {
    if (!this.isOpen()) {
      this.pendingMessages.enqueue(message);
      this.connect();
      return;
    }
    this.websocket!.send(JSON.stringify(message));
  };

  public close = (): void => {
    this.closedManually = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.websocket) {
      this.websocket!.close();
      this.websocket = null;
    }
    this.pendingMessages.clear();
  };

  public isOpen = (): boolean => {
    return this.websocket?.readyState === WebSocket.OPEN;
  };

  public isConnecting = (): boolean => {
    return this.websocket?.readyState === WebSocket.CONNECTING;
  };

  private handleOpen = (): void => {
    this.reconnectAttempt = 0;
    this.flushPendingMessages();
  };

  private handleMessage = (messageEvent: MessageEvent): void => {
    this.onMessage(messageEvent.data);
  };

  private handleError = (): void => {
    if (this.isOpen()) {
      this.websocket!.close();
    }
  };

  private handleClose = (): void => {
    this.websocket = null;
    this.scheduleReconnect();
  };

  private scheduleReconnect = () => {
    if (this.closedManually || this.reconnectTimer) {
      return;
    }

    const reconnectDelay = Math.min(
      this.reconnectInitialDelayMs * 2 ** this.reconnectAttempt,
      this.reconnectMaxDelayMs,
    );

    this.scheduleReconnectAttempt(reconnectDelay);
  };

  private scheduleReconnectAttempt = (reconnectDelay: number): void => {
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, reconnectDelay);
  };

  private flushPendingMessages = (): void => {
    if (!this.isOpen()) return;
    while (this.pendingMessages.size > 0) {
      const pendingMessage = this.pendingMessages.dequeue();
      if (!pendingMessage) break;
      this.websocket!.send(JSON.stringify(pendingMessage));
    }
  };
}

export { MeshWebSocketClient };
export type { MeshWebSocketClientOptions };
