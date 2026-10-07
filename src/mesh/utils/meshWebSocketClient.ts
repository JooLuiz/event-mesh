import type { EventMeshMessage } from "../../typing/types.js";
import { PendingMessageQueue } from "./pendingMessageQueue.js";
import type { WhenConnectedOptions } from "../typings/meshTypes.js";
import {
  INVALID_WHENCONNECTED_TIMEOUT,
  MESH_DID_NOT_CONNECT,
  SOCKET_ALREADY_CLOSED,
  SOCKET_CLOSED_BEFORE_CONNECTING,
} from "../constants/mesh.constants.js";

interface ConnectionWaiter {
  resolve: () => void;
  reject: (error: Error) => void;
  timeoutId: ReturnType<typeof setTimeout>;
}
interface MeshWebSocketClientOptions {
  gatewayUrl: string;
  gatewayPort: number;
  reconnectInitialDelayMs: number;
  reconnectMaxDelayMs: number;
  pendingMessages: PendingMessageQueue<EventMeshMessage>;
  onMessage: (rawData: string | ArrayBuffer | Blob) => void;
  getConnectionTicket?: () => string | Promise<string>;
}

class MeshWebSocketClient {
  private readonly gatewayUrl: string;
  private readonly gatewayPort: number;
  private readonly reconnectInitialDelayMs: number;
  private readonly reconnectMaxDelayMs: number;
  private readonly pendingMessages: PendingMessageQueue<EventMeshMessage>;
  private readonly onMessage: (rawData: string | ArrayBuffer | Blob) => void;
  private readonly getConnectionTicket?: () => string | Promise<string>;
  private readonly connectionWaiters = new Set<ConnectionWaiter>();

  private websocket: WebSocket | null = null;
  private closedManually = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private isOpeningConnection = false;

  constructor(options: MeshWebSocketClientOptions) {
    this.gatewayUrl = options.gatewayUrl;
    this.gatewayPort = options.gatewayPort;
    this.reconnectInitialDelayMs = options.reconnectInitialDelayMs;
    this.reconnectMaxDelayMs = options.reconnectMaxDelayMs;
    this.pendingMessages = options.pendingMessages;
    this.onMessage = options.onMessage;
    this.getConnectionTicket = options.getConnectionTicket;
  }

  private handleOpen = (): void => {
    this.reconnectAttempt = 0;
    this.flushPendingMessages();
    this.resolveConnectionWaiters();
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

  private resolveConnectionWaiter = (waiter: ConnectionWaiter): void => {
    clearTimeout(waiter.timeoutId);
    this.connectionWaiters.delete(waiter);
    waiter.resolve();
  };

  private resolveConnectionWaiters = (): void => {
    this.connectionWaiters.forEach((waiter) => {
      this.resolveConnectionWaiter(waiter);
    });
  };

  private rejectConnectionWaiters = (error: Error): void => {
    this.connectionWaiters.forEach((waiter) => {
      clearTimeout(waiter.timeoutId);
      waiter.reject(error);
    });
    this.connectionWaiters.clear();
  };

  private openConnection = (): void => {
    if (
      this.closedManually ||
      this.websocket ||
      this.isOpeningConnection ||
      this.isOpen() ||
      this.isConnecting()
    ) {
      return;
    }

    if (!this.getConnectionTicket) {
      this.createWebSocket();
      return;
    }

    this.isOpeningConnection = true;
    void this.openTicketedConnection();
  };

  private openTicketedConnection = async (): Promise<void> => {
    try {
      const ticket = await this.getConnectionTicket?.();

      if (this.closedManually) {
        return;
      }

      this.createWebSocket(ticket);
    } catch (connectionError) {
      this.scheduleReconnect();
    } finally {
      this.isOpeningConnection = false;
    }
  };

  private createWebSocket = (ticket?: string): void => {
    const gatewayAddress = `${this.gatewayUrl}:${this.gatewayPort}`;

    if (!ticket) {
      this.createSocket(gatewayAddress);
      return;
    }

    const gatewayEndpoint = new URL(gatewayAddress);
    gatewayEndpoint.searchParams.set("ticket", ticket);
    this.createSocket(gatewayEndpoint.toString());
  };

  private createSocket = (gatewayAddress: string): void => {
    const websocket = new WebSocket(gatewayAddress);

    websocket.onopen = () => this.handleOpen();
    websocket.onmessage = (messageEvent: MessageEvent) =>
      this.handleMessage(messageEvent);
    websocket.onerror = () => this.handleError();
    websocket.onclose = () => this.handleClose();

    this.websocket = websocket;
  };

  public connect = (): void => {
    this.openConnection();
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
    this.rejectConnectionWaiters(new Error(SOCKET_CLOSED_BEFORE_CONNECTING));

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

  public whenConnected = (options?: WhenConnectedOptions): Promise<void> => {
    const timeoutMs = options?.timeoutMs ?? 5_000;
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new Error(INVALID_WHENCONNECTED_TIMEOUT);
    }

    if (this.closedManually) {
      return Promise.reject(new Error(SOCKET_ALREADY_CLOSED));
    }

    if (this.isOpen()) {
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      const waiter: ConnectionWaiter = {
        resolve,
        reject,
        timeoutId: setTimeout(() => {
          this.connectionWaiters.delete(waiter);
          reject(new Error(MESH_DID_NOT_CONNECT(timeoutMs)));
        }, timeoutMs),
      };

      this.connectionWaiters.add(waiter);
      this.connect();

      if (this.isOpen()) {
        this.resolveConnectionWaiter(waiter);
      }
    });
  };
}

export { MeshWebSocketClient };
export type { MeshWebSocketClientOptions };
