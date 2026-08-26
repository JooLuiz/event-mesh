import { WebSocket, WebSocketServer, type RawData } from "ws";
import { createServer, type Server as HttpServer } from "node:http";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import { randomUUID } from "node:crypto";
import type {
  AuthenticateConnection,
  AuthorizeMessage,
  EventMeshGatewayConfig,
  GatewayClientConnection,
  GatewayConnectionContext,
  GatewayCredential,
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
import {
  isObject,
  validateMessageFormat,
} from "../utils/shared.validations.js";
import { validateEventGatewayConfigs } from "./utils/gateway.validations.js";
import { handleMessageTraceId } from "../utils/traceIdHandler.js";
import {
  createGatewayConnectionContext,
  rejectUnauthorizedUpgrade,
} from "./utils/gatewayConnectionAuth.js";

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
  private readonly authenticateConnection?: AuthenticateConnection;
  private readonly authorizeMessage?: AuthorizeMessage;
  private webSocketServer: WebSocketServer | null = null;
  private httpServer: HttpServer | null = null;
  private readonly connectedClients = new Map<
    string,
    GatewayClientConnection
  >();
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
    this.authenticateConnection = options?.authenticateConnection;
    this.authorizeMessage = options?.authorizeMessage;
  }

  private acceptClient = (
    clientSocket: WebSocket,
    credential: GatewayCredential | null,
  ): void => {
    const clientId = randomUUID();
    this.connectedClients.set(clientId, {
      socket: clientSocket,
      credential,
    });
    this.onClientConnect?.(clientId);
    clientSocket.on("message", (rawMessage: RawData) => {
      void handleIncomingMessage({
        sourceClientId: clientId,
        credential,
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
        authorizeMessage: this.authorizeMessage,
      }).catch((error: unknown) => {
        this.onMessageError?.(clientId, error);
      });
    });
    clientSocket.on("close", () => {
      this.connectedClients.delete(clientId);
      this.onClientDisconnect?.(clientId);
    });
  };

  private handleHttpUpgrade = async (
    request: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): Promise<void> => {
    const connectionContext = createGatewayConnectionContext(request);
    const credential =
      await this.resolveConnectionCredential(connectionContext);

    if (this.authenticateConnection && credential === null) {
      rejectUnauthorizedUpgrade(socket);
      return;
    }

    if (!this.webSocketServer) {
      socket.destroy();
      return;
    }

    this.webSocketServer.handleUpgrade(
      request,
      socket,
      head,
      (clientSocket) => {
        this.acceptClient(clientSocket, credential);
      },
    );
  };

  private resolveConnectionCredential = async (
    context: GatewayConnectionContext,
  ): Promise<GatewayCredential | null> => {
    if (!this.authenticateConnection) {
      return null;
    }

    try {
      const credential = await this.authenticateConnection(context);
      if (!isObject(credential)) return null;

      return credential;
    } catch {
      return null;
    }
  };

  public start = (): Promise<void> => {
    return new Promise((resolve, reject) => {
      if (this.webSocketServer || this.httpServer) {
        reject(new Error(EVENT_GATEWAY_ALREADY_STARTED));
        return;
      }

      const httpServer = createServer((_request, response) => {
        response.writeHead(404);
        response.end();
      });

      const webSocketServer = new WebSocketServer({ noServer: true });

      this.httpServer = httpServer;
      this.webSocketServer = webSocketServer;

      httpServer.once("error", (serverError: NodeJS.ErrnoException) => {
        this.httpServer = null;
        this.webSocketServer = null;
        if (serverError.code === "EADDRINUSE") {
          reject(new Error(PORT_ALREADY_IN_USE(this.gatewayPort)));
          return;
        }
        reject(serverError);
      });

      httpServer.on("upgrade", (request, socket, head) => {
        void this.handleHttpUpgrade(request, socket, head).catch(() => {
          if (!socket.destroyed) {
            rejectUnauthorizedUpgrade(socket);
          }
        });
      });

      httpServer.once("listening", () => {
        resolve();
      });

      httpServer.listen(this.gatewayPort);
    });
  };

  public stop = (): Promise<void> => {
    return new Promise((resolve, reject) => {
      if (!this.webSocketServer && !this.httpServer) {
        resolve();
        return;
      }

      this.connectedClients.forEach((connection) => {
        connection.socket.close();
      });

      this.connectedClients.clear();
      this.subscribers.clear();

      const webSocketServer = this.webSocketServer;
      const httpServer = this.httpServer;

      this.webSocketServer = null;
      this.httpServer = null;

      EventMeshGateway.instance = null;
      EventMeshGateway.onInstanceDestroyed?.();

      const finishHttpClose = (closeError?: Error) => {
        if (closeError) {
          reject(closeError);
          return;
        }

        resolve();
      };

      if (webSocketServer) {
        webSocketServer.close((webSocketCloseError) => {
          if (webSocketCloseError) {
            reject(webSocketCloseError);
            return;
          }

          if (!httpServer) {
            resolve();
            return;
          }

          httpServer.close(finishHttpClose);
        });

        return;
      }

      if (!httpServer) {
        resolve();
        return;
      }
      httpServer.close(finishHttpClose);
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
      const targetSocket = this.connectedClients.get(
        input.targetClientId,
      )?.socket;
      if (targetSocket && targetSocket.readyState === targetSocket.OPEN) {
        targetSocket.send(serializedMessage);
      }
      return;
    }

    this.connectedClients.forEach((connectedClient) => {
      if (connectedClient.socket.readyState !== connectedClient.socket.OPEN)
        return;
      connectedClient.socket.send(serializedMessage);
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
