import { WebSocket, WebSocketServer, type RawData } from "ws";
import { randomUUID } from "node:crypto";
import type {
  EventMeshGatewayConfig,
  GatewayIncomingMessageWithClientId,
  GatewayPublishInput,
  GatewayReplyInput,
  GatewaySubscriberCallback,
  GatewaySubscriberErrorContext,
  PeerRebroadcastPolicy,
} from "./typings/gatewayTypes.js";
import { handleIncomingMessage } from "./utils/messageHandler.js";
import type { GenericSubscribers } from "../typing/types.js";
import { validateSubscription } from "../utils/validateSubscription.js";
import { registerSubscriber } from "../utils/registerSubscriber.js";
import {
  DEFAULT_INVALID_SUBSCRIPTION_ERROR,
  GATEWAY_ORIGIN,
} from "../constants/shared.constants.js";
import {
  DEFAULT_PEER_REBROADCAST_POLICY,
  EVENT_GATEWAY_ALREADY_STARTED,
  PORT_ALREADY_IN_USE,
} from "./constants/gateway.constants.js";
import { validateMessageFormat } from "../utils/shared.validations.js";
import { validateEventGatewayConfigs } from "./utils/gateway.validations.js";
import { handleMessageTraceId } from "../utils/traceIdHandler.js";

class EventMeshGateway {
  //This guarantees that we don't duplicate the EventMeshGateway instance
  private static instance: EventMeshGateway | null = null;
  private static onInstanceDestroyed: (() => void) | null = null;
  public static getInstance(
    options?: EventMeshGatewayConfig,
  ): EventMeshGateway {
    if (!EventMeshGateway.instance) {
      EventMeshGateway.instance = new EventMeshGateway(options);
    }
    return EventMeshGateway.instance;
  }

  public static setOnInstanceDestroyed(callback: (() => void) | null): void {
    EventMeshGateway.onInstanceDestroyed = callback;
  }

  //Private READONLY Variables
  private readonly gatewayPort: number;
  private readonly onClientConnect?: (clientId: string) => void;
  private readonly onClientDisconnect?: (clientId: string) => void;
  private readonly onMessageError?: (clientId: string, error: unknown) => void;
  private readonly onSubscriberError?: (
    context: GatewaySubscriberErrorContext,
  ) => void;
  private readonly peerRebroadcastPolicy: PeerRebroadcastPolicy;
  private webSocketServer: WebSocketServer | null = null;
  private readonly connectedClients = new Map<string, WebSocket>();
  private readonly subscribers: GenericSubscribers<GatewaySubscriberCallback> =
    new Map<string, Map<string, Set<GatewaySubscriberCallback>>>();
  private readonly assignMessageTraceId: boolean;
  private readonly traceIdFactory: () => string;

  //Constructor
  private constructor(options?: EventMeshGatewayConfig) {
    const hasValidConfigs = validateEventGatewayConfigs(options);
    if (!hasValidConfigs.isValid) throw new Error(hasValidConfigs.errorMessage);

    this.gatewayPort = options?.gatewayPort ?? 3002;
    this.onClientConnect = options?.onClientConnect;
    this.onClientDisconnect = options?.onClientDisconnect;
    this.onMessageError = options?.onMessageError;
    this.onSubscriberError = options?.onSubscriberError;
    this.peerRebroadcastPolicy =
      options?.peerRebroadcastPolicy ?? DEFAULT_PEER_REBROADCAST_POLICY;
    this.assignMessageTraceId = options?.assignMessageTraceId ?? true;
    this.traceIdFactory = options?.traceIdFactory ?? randomUUID;
  }

  public start = (): Promise<void> => {
    return new Promise((resolve, reject) => {
      if (this.webSocketServer) {
        reject(new Error(EVENT_GATEWAY_ALREADY_STARTED));
        return;
      }

      const webSocketServer = new WebSocketServer({ port: this.gatewayPort });
      this.webSocketServer = webSocketServer;
      webSocketServer.once("error", (serverError: NodeJS.ErrnoException) => {
        this.webSocketServer = null;
        if (serverError.code === "EADDRINUSE") {
          reject(new Error(PORT_ALREADY_IN_USE(this.gatewayPort)));
          return;
        }
        reject(serverError);
      });

      webSocketServer.once("listening", () => {
        webSocketServer.on("connection", (clientSocket: WebSocket) => {
          const clientId = randomUUID();
          this.connectedClients.set(clientId, clientSocket);
          this.onClientConnect?.(clientId);

          clientSocket.on("message", (rawMessage: RawData) => {
            handleIncomingMessage({
              sourceClientId: clientId,
              clientSocket,
              rawMessage,
              connectedClients: this.connectedClients,
              subscribers: this.subscribers,
              handleMessageError: (error: unknown) => {
                this.onMessageError?.(clientId, error);
              },
              handleSubscriberError: (
                context: Omit<GatewaySubscriberErrorContext, "sourceClientId">,
              ) => {
                this.onSubscriberError?.({
                  sourceClientId: clientId,
                  ...context,
                });
              },
              peerRebroadcastPolicy: this.peerRebroadcastPolicy,
              assignMessageTraceId: this.assignMessageTraceId,
              traceIdFactory: this.traceIdFactory,
            });
          });

          clientSocket.on("close", () => {
            this.connectedClients.delete(clientId);
            this.onClientDisconnect?.(clientId);
          });
        });
        resolve();
      });
    });
  };

  public stop = (): Promise<void> => {
    return new Promise((resolve, reject) => {
      if (!this.webSocketServer) {
        resolve();
        return;
      }
      this.connectedClients.forEach((clientSocket) => clientSocket.close());
      this.connectedClients.clear();
      this.subscribers.clear();
      this.webSocketServer.close((closeError: unknown) => {
        this.webSocketServer = null;
        EventMeshGateway.instance = null;
        if (closeError) {
          reject(closeError);
          return;
        }
        resolve();
      });

      EventMeshGateway.onInstanceDestroyed?.();
    });
  };

  public publish = (input: GatewayPublishInput): void => {
    const validationResp = validateMessageFormat(
      "distributed",
      input.topic,
      input.event,
      input.payload,
      GATEWAY_ORIGIN,
      undefined,
      undefined,
      input.traceId,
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

    const serializedMessage = JSON.stringify(typedMessage);

    if (input.targetClientId) {
      const targetSocket = this.connectedClients.get(input.targetClientId);
      if (targetSocket && targetSocket.readyState === targetSocket.OPEN) {
        targetSocket.send(serializedMessage);
      }
      return;
    }

    this.connectedClients.forEach((clientSocket) => {
      if (clientSocket.readyState !== clientSocket.OPEN) return;
      clientSocket.send(serializedMessage);
    });
  };

  public subscribe = (
    topic: string,
    event: string,
    callback: GatewaySubscriberCallback,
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

  public reply = (
    incomingMessage: GatewayIncomingMessageWithClientId,
    reply: GatewayReplyInput,
  ): void => {
    this.publish({
      ...reply,
      traceId: reply.traceId ?? incomingMessage.traceId,
      targetClientId: incomingMessage.sourceClientId,
    });
  };
}

export { EventMeshGateway };
