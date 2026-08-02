import type {
  DeliveryScheduler,
  EventMeshCallback,
  EventMeshConfig,
  EventMeshSubscribers,
  PublishOptions,
} from "./typings/meshTypes.js";
import {
  DEFAULT_ENABLE_WEBSOCKET,
  DEFAULT_GATEWAY_PORT,
  DEFAULT_GATEWAY_URL,
  DEFAULT_RECONNECT_INITIAL_DELAY_MS,
  DEFAULT_RECONNECT_MAX_DELAY_MS,
  DEFAULT_PENDING_MESSAGES_MAX_SIZE,
  MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED,
  DEFAULT_DELIVERY_MODE,
  MESH_ORIGIN,
  DEFAULT_QUEUE_OVERFLOW_POLICY,
} from "../utils/constants.js";
import type {
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
} from "../typing/types.js";
import {
  validateEventMeshConfigs,
  validateMessageFormat,
} from "../utils/validations.js";
import { validateSubscription } from "../utils/validateSubscription.js";
import { registerSubscriber } from "../utils/registerSubscriber.js";
import { PendingMessageQueue } from "./utils/pendingMessageQueue.js";
import { MeshWebSocketClient } from "./utils/meshWebSocketClient.js";
import {
  handleIncomingMessage,
  triggerMessageToSubscribers,
} from "./utils/messageHandler.js";
import { createDeliveryScheduler } from "./utils/schedulers/createDeliveryScheduler.js";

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
  private readonly enableWebSocket: boolean;
  private readonly subscribers: EventMeshSubscribers = new Map<
    string,
    Map<string, Set<EventMeshCallback>>
  >();
  private readonly deliveryScheduler: DeliveryScheduler;

  //General Variables
  private webSocketClient: MeshWebSocketClient | null;

  private triggerMessageToSocket = (message: EventMeshMessage): void => {
    if (!this.enableWebSocket) return;
    if (!this.webSocketClient) {
      throw new Error(MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED);
    }
    this.webSocketClient.send(message);
  };

  //Constructor
  private constructor(options?: EventMeshConfig) {
    const hasValidConfigs = validateEventMeshConfigs(options);
    if (!hasValidConfigs.isValid) throw new Error(hasValidConfigs.errorMessage);
    this.deliveryScheduler = createDeliveryScheduler(
      options?.deliveryMode ?? DEFAULT_DELIVERY_MODE,
      options?.deliverySchedulerConfig,
    );

    const gatewayUrl = options?.gatewayUrl ?? DEFAULT_GATEWAY_URL;
    const gatewayPort = options?.gatewayPort ?? DEFAULT_GATEWAY_PORT;
    this.enableWebSocket = options?.enableWebSocket ?? DEFAULT_ENABLE_WEBSOCKET;

    if (!this.enableWebSocket) {
      this.webSocketClient = null;
      return;
    }

    const pendingMessages = new PendingMessageQueue({
      maxSize:
        options?.pendingMessagesMaxSize ?? DEFAULT_PENDING_MESSAGES_MAX_SIZE,
      overflowPolicy:
        options?.pendingMessagesOverflowPolicy ?? DEFAULT_QUEUE_OVERFLOW_POLICY,
      onDropped: options?.onPendingMessageDropped,
    });

    this.webSocketClient = new MeshWebSocketClient({
      gatewayUrl,
      gatewayPort,
      reconnectInitialDelayMs:
        options?.reconnectInitialDelayMs ?? DEFAULT_RECONNECT_INITIAL_DELAY_MS,
      reconnectMaxDelayMs:
        options?.reconnectMaxDelayMs ?? DEFAULT_RECONNECT_MAX_DELAY_MS,
      pendingMessages,
      onMessage: (rawData) =>
        handleIncomingMessage(
          rawData,
          this.subscribers,
          this.deliveryScheduler,
        ),
    });

    this.webSocketClient.connect();
  }

  //Public Functions
  public close = () => {
    if (this.webSocketClient) {
      this.webSocketClient.close();
    }

    if (EventMesh.instance) {
      EventMesh.instance = null;
    }

    this.deliveryScheduler.clear();
    this.subscribers.clear();
  };

  public publish = (
    topic: string,
    event: string,
    payload: EventMeshPayload,
    scope: EventMeshScope = "local",
    options?: PublishOptions,
  ): void => {
    const validationResp = validateMessageFormat(
      scope,
      topic,
      event,
      payload,
      MESH_ORIGIN,
      options?.broadcastToPeers,
    );

    if (!validationResp.isValid) {
      throw new Error(validationResp.errorMessage);
    }

    triggerMessageToSubscribers(
      validationResp.typedMessage,
      this.subscribers,
      this.deliveryScheduler,
    );

    if (scope === "distributed" && this.enableWebSocket) {
      this.triggerMessageToSocket(validationResp.typedMessage);
    }
  };

  public subscribe = (
    topic: string,
    event: string,
    callback: EventMeshCallback,
  ): (() => void) => {
    const validateSubscriptionResp = validateSubscription(topic, event);

    if (!validateSubscriptionResp.isValid) {
      throw new Error(validateSubscriptionResp.errorMessage);
    }

    return registerSubscriber(this.subscribers, topic, event, callback);
  };
}

export { EventMesh };
