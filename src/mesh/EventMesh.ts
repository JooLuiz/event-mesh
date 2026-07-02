import type {
  EventMeshCallback,
  EventMeshConfig,
  EventMeshSubscribers,
} from "./typings/meshTypes.js";
import { connect, scheduleReconnect } from "./utils/meshConnection.js";
import {
  CALLBACK_ERROR,
  DEFAULT_ENABLE_WEBSOCKET,
  DEFAULT_GATEWAY_PORT,
  DEFAULT_GATEWAY_URL,
  DEFAULT_INVALID_SUBSCRIPTION_ERROR,
  DEFAULT_RECONNECT_INITIAL_DELAY_MS,
  DEFAULT_RECONNECT_MAX_DELAY_MS,
  SUBSCRIBERS_ERROR,
} from "../utils/constants.js";
import type {
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
} from "../typing/types.js";
import {
  validateIncomingMessage,
  validateMessageFormat,
} from "../utils/validations.js";
import { getSubscribersToBeTriggered } from "../utils/getSubscribers.js";
import { validateSubscription } from "../utils/validateSubscribers.js";
import { registerSubscriber } from "../utils/registerSubscribers.js";

class EventMesh {
  //This guarantees that we don't duplicate the EventMesh instance
  private static instance: EventMesh | null = null;
  public static getInstance(options?: EventMeshConfig): EventMesh {
    if (!EventMesh.instance) {
      EventMesh.instance = new EventMesh(options);
    }
    return EventMesh.instance;
  }

  //Config READONLY Variables
  private readonly gatewayUrl: string;
  private readonly gatewayPort: number;
  private readonly reconnectInitialDelayMs: number;
  private readonly reconnectMaxDelayMs: number;
  private readonly enableWebSocket: boolean;
  private readonly subscribers: EventMeshSubscribers = new Map<
    string,
    Map<string, Set<EventMeshCallback>>
  >();
  private readonly pendingMessages: EventMeshMessage[] = [];

  //General Variables
  private websocket: WebSocket | null = null;
  private closedManually = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  //Private Connection Functions
  private onWebsocketOpen = () => {
    this.reconnectAttempt = 0;
    this.flushPendingMessages();
  };

  private onWebsocketMessage = (messageEvent: MessageEvent): void => {
    this.handleIncomingMessage(messageEvent.data);
  };

  private onWebsocketError = (): void => {
    if (this.websocket && this.websocket.readyState === WebSocket.OPEN) {
      this.websocket.close();
    }
  };

  private onWebsocketReconnectAttempt = (reconnectDelay: number): void => {
    if (!this.enableWebSocket) return;

    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      this.connectToWebsocket();
    }, reconnectDelay);
  };

  private onWebsocketClose = (): void => {
    const {
      closedManually,
      reconnectAttempt,
      reconnectTimer,
      reconnectInitialDelayMs,
      reconnectMaxDelayMs,
      onWebsocketReconnectAttempt: onReconnectAttempt,
    } = this;

    this.websocket = null;

    scheduleReconnect({
      closedManually,
      reconnectAttempt,
      reconnectTimer,
      reconnectInitialDelayMs,
      reconnectMaxDelayMs,
      onReconnectAttempt,
    });
  };

  private connectToWebsocket = (): void => {
    const {
      closedManually,
      websocket,
      gatewayUrl,
      gatewayPort,
      onWebsocketOpen: onOpen,
      onWebsocketMessage: onMessage,
      onWebsocketError: onError,
      onWebsocketClose: onClose,
    } = this;

    const createdWebsocket = connect({
      closedManually,
      websocket,
      gatewayUrl,
      gatewayPort,
      onOpen,
      onMessage,
      onError,
      onClose,
    });

    if (createdWebsocket) this.websocket = createdWebsocket;
  };

  //Private Message Handler Functions
  private localTrigger = (message: EventMeshMessage): void => {
    const callbacks = getSubscribersToBeTriggered(this.subscribers, message);

    if (!callbacks || callbacks.size === 0) {
      return;
    }

    callbacks.forEach((callback) => {
      try {
        callback(message);
      } catch (err) {
        console.error(CALLBACK_ERROR, err);
      }
    });
  };

  private distributedTrigger = (message: EventMeshMessage): void => {
    if (!this.enableWebSocket) return;

    if (!this.websocket || this.websocket.readyState !== WebSocket.OPEN) {
      this.pendingMessages.push(message);
      this.connectToWebsocket();
      return;
    }

    this.websocket.send(JSON.stringify(message));
  };

  private flushPendingMessages = (): void => {
    if (!this.websocket || this.websocket.readyState !== WebSocket.OPEN) {
      return;
    }

    while (this.pendingMessages.length > 0) {
      const pendingMessage = this.pendingMessages.shift();

      if (!pendingMessage) {
        break;
      }

      this.websocket.send(JSON.stringify(pendingMessage));
    }
  };

  private handleIncomingMessage = (
    rawData: string | ArrayBuffer | Blob,
  ): void => {
    if (typeof rawData !== "string") {
      return;
    }

    try {
      const validatedMessage = validateIncomingMessage(rawData);

      if (!validatedMessage.isValid || !validatedMessage.typedMessage) {
        return;
      }

      this.localTrigger(validatedMessage.typedMessage);
    } catch (err) {
      console.error(SUBSCRIBERS_ERROR, err);
      return;
    }
  };

  //Constructor
  private constructor(options?: EventMeshConfig) {
    this.gatewayUrl = options?.gatewayUrl ?? DEFAULT_GATEWAY_URL;
    this.gatewayPort = options?.gatewayPort ?? DEFAULT_GATEWAY_PORT;
    this.reconnectInitialDelayMs =
      options?.reconnectInitialDelayMs ?? DEFAULT_RECONNECT_INITIAL_DELAY_MS;
    this.reconnectMaxDelayMs =
      options?.reconnectMaxDelayMs ?? DEFAULT_RECONNECT_MAX_DELAY_MS;
    this.enableWebSocket = options?.enableWebSocket ?? DEFAULT_ENABLE_WEBSOCKET;

    if (this.enableWebSocket) {
      this.connectToWebsocket();
    }
  }

  //Public Functions
  public close = () => {
    this.closedManually = true;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    if (this.websocket) {
      this.websocket.close();
      this.websocket = null;
    }

    if (this.pendingMessages) {
      this.pendingMessages.length = 0;
    }

    if (this.subscribers) {
      this.subscribers.clear();
    }
  };

  public publish = (
    topic: string,
    event: string,
    payload: EventMeshPayload,
    scope: EventMeshScope = "local",
  ): void => {
    const validationResp = validateMessageFormat(scope, topic, event, payload);

    if (!validationResp.isValid) {
      throw new Error(validationResp.errorMessage);
    }

    const message: EventMeshMessage = {
      scope,
      topic,
      event,
      payload,
    };

    this.localTrigger(message);

    if (scope === "distributed" && this.enableWebSocket) {
      this.distributedTrigger(message);
    }
  };

  public subscribe = (
    topic: string,
    event: string,
    callback: EventMeshCallback,
  ): (() => void) => {
    const validateSubscriptionResp = validateSubscription(topic, event);

    if (!validateSubscriptionResp.isValid) {
      throw new Error(
        validateSubscriptionResp.errorMessage ??
          DEFAULT_INVALID_SUBSCRIPTION_ERROR,
      );
    }

    return registerSubscriber(this.subscribers, topic, event, callback);
  };
}

export { EventMesh };
