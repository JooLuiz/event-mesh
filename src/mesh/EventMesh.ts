import type {
  DeliveryScheduler,
  EventMeshCallback,
  EventMeshConfig,
  EventMeshSubscribers,
  MeshPublishInput,
  WhenConnectedOptions,
} from "./typings/meshTypes.js";
import { MESH_ORIGIN } from "../constants/shared.constants.js";
import type { EventMeshMessage } from "../typing/types.js";
import { validateMessageFormat } from "../utils/shared.validations.js";
import { validateSubscription } from "../utils/validateSubscription.js";
import { registerSubscriber } from "../utils/registerSubscriber.js";
import { PendingMessageQueue } from "./utils/pendingMessageQueue.js";
import { MeshWebSocketClient } from "./utils/meshWebSocketClient.js";
import {
  handleIncomingMessage,
  triggerMessageToSubscribers,
} from "./utils/messageHandler.js";
import { createDeliveryScheduler } from "./utils/schedulers/createDeliveryScheduler.js";
import {
  MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED,
  DEFAULT_DELIVERY_MODE,
  DEFAULT_GATEWAY_URL,
  DEFAULT_GATEWAY_PORT,
  DEFAULT_ENABLE_WEBSOCKET,
  DEFAULT_PENDING_MESSAGES_MAX_SIZE,
  DEFAULT_QUEUE_OVERFLOW_POLICY,
  DEFAULT_RECONNECT_INITIAL_DELAY_MS,
  DEFAULT_RECONNECT_MAX_DELAY_MS,
  REQUIRED_WHENCONNECTED_CONFIG,
} from "./constants/mesh.constants.js";
import { validateEventMeshConfigs } from "./utils/mesh.validations.js";
import { handleMessageTraceId } from "../utils/traceIdHandler.js";

class EventMesh {
  //This guarantees that we don't duplicate the EventMesh instance
  private static instance: EventMesh | null = null;
  private static onInstanceDestroyed: (() => void) | null = null;

  public static getInstance(options?: EventMeshConfig): EventMesh {
    if (!EventMesh.instance) {
      EventMesh.instance = new EventMesh(options);
    }

    return EventMesh.instance;
  }

  public static setOnInstanceDestroyed(callback: (() => void) | null): void {
    EventMesh.onInstanceDestroyed = callback;
  }

  //Config READONLY Variables
  private readonly enableWebSocket: boolean;
  private readonly subscribers: EventMeshSubscribers = new Map<
    string,
    Map<string, Set<EventMeshCallback>>
  >();
  private readonly deliveryScheduler: DeliveryScheduler;
  private readonly assignMessageTraceId: boolean;
  private readonly traceIdFactory: () => string;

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

    this.assignMessageTraceId =
      options?.assignMessageTraceId ?? this.enableWebSocket;
    this.traceIdFactory =
      options?.traceIdFactory ?? (() => globalThis.crypto.randomUUID());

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
      getConnectionTicket: options?.getConnectionTicket,
      onMessage: (rawData) =>
        handleIncomingMessage(
          rawData,
          this.subscribers,
          this.deliveryScheduler,
          this.assignMessageTraceId,
          this.traceIdFactory,
        ),
    });

    this.webSocketClient.connect();
  }

  //Public Functions
  public close = () => {
    if (this.webSocketClient) {
      this.webSocketClient.close();
    }

    this.deliveryScheduler.clear();
    this.subscribers.clear();

    if (EventMesh.instance) {
      EventMesh.instance = null;
    }

    EventMesh.onInstanceDestroyed?.();
  };

  public publish = (input: MeshPublishInput): void => {
    const { scope, topic, event, payload, broadcastToPeers, traceId } = input;

    const validationResp = validateMessageFormat(
      scope ?? "local",
      topic,
      event,
      payload,
      MESH_ORIGIN,
      broadcastToPeers,
      undefined,
      traceId,
    );

    if (!validationResp.isValid) {
      throw new Error(validationResp.errorMessage);
    }

    const { typedMessage: validatedMessage } = validationResp;

    const typedMessage = handleMessageTraceId(
      validatedMessage,
      this.assignMessageTraceId,
      this.traceIdFactory,
    );

    triggerMessageToSubscribers(
      typedMessage,
      this.subscribers,
      this.deliveryScheduler,
    );

    if (scope === "distributed" && this.enableWebSocket) {
      this.triggerMessageToSocket(typedMessage);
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

  public whenConnected = (options?: WhenConnectedOptions): Promise<void> => {
    if (!this.enableWebSocket || !this.webSocketClient) {
      return Promise.reject(new Error(REQUIRED_WHENCONNECTED_CONFIG));
    }

    return this.webSocketClient.whenConnected(options);
  };
}

export { EventMesh };
