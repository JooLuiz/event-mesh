import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import WebSocket from "ws";
import { GATEWAY_SUBSCRIBER_ERROR } from "../../constants/gateway.constants.js";
import { registerSubscriber } from "../../../utils/registerSubscriber.js";
import type {
  GatewaySubscriberCallback,
  HandleIncomingMessageInput,
} from "../../typings/gatewayTypes.js";
import { handleIncomingMessage } from "../../utils/messageHandler.js";
import {
  createHandleIncomingMessageInput,
  createMockSocket,
  createValidGatewayRawMessage,
} from "./messageHandler.test.helpers.js";

describe("gateway handleIncomingMessage", () => {
  let consoleErrorSpy: ReturnType<typeof jest.spyOn>;

  beforeEach(() => {
    consoleErrorSpy = jest.spyOn(console, "error").mockImplementation(() => {});
  });

  afterEach(() => {
    consoleErrorSpy.mockRestore();
  });

  describe("rebroadcast policy", () => {
    it("rebroadcasts to peers when policy is always", () => {
      const originSocket = createMockSocket();
      const peerSocket = createMockSocket();
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", peerSocket],
      ]);

      handleIncomingMessage({
        ...createHandleIncomingMessageInput({ connectedClients }),
        peerRebroadcastPolicy: "always",
      });

      expect(peerSocket.send).toHaveBeenCalledTimes(1);
      expect(originSocket.send).not.toHaveBeenCalled();
    });

    it("does not rebroadcast when policy is never", () => {
      const originSocket = createMockSocket();
      const peerSocket = createMockSocket();
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", peerSocket],
      ]);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          peerRebroadcastPolicy: "never",
          rawMessage: createValidGatewayRawMessage({ broadcastToPeers: true }),
        }),
      );

      expect(peerSocket.send).not.toHaveBeenCalled();
    });

    it("rebroadcasts per message only when broadcastToPeers is true", () => {
      const originSocket = createMockSocket();
      const peerSocket = createMockSocket();
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", peerSocket],
      ]);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          peerRebroadcastPolicy: "perMessage",
          rawMessage: createValidGatewayRawMessage({ broadcastToPeers: true }),
        }),
      );

      expect(peerSocket.send).toHaveBeenCalledTimes(1);

      peerSocket.send.mockClear();

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          peerRebroadcastPolicy: "perMessage",
          rawMessage: createValidGatewayRawMessage({ broadcastToPeers: false }),
        }),
      );

      expect(peerSocket.send).not.toHaveBeenCalled();
    });

    it("skips non-open peers during rebroadcast", () => {
      const originSocket = createMockSocket();
      const closedPeerSocket = createMockSocket(WebSocket.CLOSED);
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", closedPeerSocket],
      ]);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          peerRebroadcastPolicy: "always",
        }),
      );

      expect(closedPeerSocket.send).not.toHaveBeenCalled();
    });
  });

  describe("subscribers", () => {
    it("returns early when there are no matching subscribers", () => {
      const handleSubscriberError = jest.fn();

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          subscribers: new Map(),
          handleSubscriberError,
        }),
      );

      expect(handleSubscriberError).not.toHaveBeenCalled();
    });

    it("notifies matching subscribers with the incoming message shape", () => {
      const subscribers = new Map();
      const callback = jest.fn<GatewaySubscriberCallback>();
      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createHandleIncomingMessageInput({ subscribers }),
      );

      expect(callback).toHaveBeenCalledWith(
        expect.objectContaining({
          sourceClientId: "client-a",
          topic: "orders.created",
          event: "orderCreated",
          payload: { id: 1 },
          origin: "mesh",
        }),
      );
    });

    it("reports sync subscriber errors through handleSubscriberError", () => {
      const handleSubscriberError = jest.fn();
      const subscribers = new Map();
      registerSubscriber(subscribers, "orders.created", "orderCreated", () => {
        throw new Error("sync subscriber failure");
      });

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          subscribers,
          handleSubscriberError,
        }),
      );

      expect(handleSubscriberError).toHaveBeenCalledWith(
        expect.objectContaining({
          topic: "orders.created",
          event: "orderCreated",
          error: expect.any(Error),
        }),
      );
    });

    it("reports async subscriber errors through handleSubscriberError", async () => {
      const handleSubscriberError = jest.fn();
      const subscribers = new Map();
      registerSubscriber(
        subscribers,
        "orders.created",
        "orderCreated",
        async () => {
          throw new Error("async subscriber failure");
        },
      );

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          subscribers,
          handleSubscriberError,
        }),
      );

      await new Promise((resolve) => setTimeout(resolve, 10));

      expect(handleSubscriberError).toHaveBeenCalledWith(
        expect.objectContaining({
          topic: "orders.created",
          event: "orderCreated",
          error: expect.any(Error),
        }),
      );
    });

    it("logs subscriber errors when handleSubscriberError is not provided", async () => {
      const subscribers = new Map();
      registerSubscriber(
        subscribers,
        "orders.created",
        "orderCreated",
        async () => {
          throw new Error("async subscriber failure");
        },
      );

      const input = createHandleIncomingMessageInput({ subscribers });
      const inputWithoutHandler = {
        ...input,
        handleSubscriberError: undefined,
      } as HandleIncomingMessageInput;

      handleIncomingMessage(inputWithoutHandler);

      await new Promise((resolve) => setTimeout(resolve, 10));

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        GATEWAY_SUBSCRIBER_ERROR,
        expect.any(Error),
      );
    });
  });

  describe("message errors", () => {
    it("calls handleMessageError when rawMessage.toString throws", () => {
      const handleMessageError = jest.fn();
      const rawMessage = {
        toString: () => {
          throw new Error("cannot stringify");
        },
      };

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          rawMessage,
          handleMessageError,
        }),
      );

      expect(handleMessageError).toHaveBeenCalledWith(expect.any(Error));
    });

    it("calls handleMessageError when validation fails", () => {
      const handleMessageError = jest.fn();

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          rawMessage: Buffer.from("{ invalid json"),
          handleMessageError,
        }),
      );

      expect(handleMessageError).toHaveBeenCalledWith(expect.any(Error));
    });

    it("logs message errors when handleMessageError is not provided", () => {
      const input = createHandleIncomingMessageInput({
        rawMessage: Buffer.from("{ invalid json"),
      });
      const inputWithoutHandler = {
        ...input,
        handleMessageError: undefined,
      } as HandleIncomingMessageInput;

      handleIncomingMessage(inputWithoutHandler);

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        expect.stringContaining(
          "An error happened when processing a message in client client-a",
        ),
      );
    });
  });

  describe("traceId assignment", () => {
    it("leaves traceId undefined for subscribers when assign is disabled", () => {
      const subscribers = new Map();
      const callback = jest.fn<GatewaySubscriberCallback>();
      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          subscribers,
          assignMessageTraceId: false,
        }),
      );

      expect(callback).toHaveBeenCalledTimes(1);
      const deliveredMessage = callback.mock.calls[0]?.[0];
      expect(deliveredMessage).toEqual(
        expect.objectContaining({
          topic: "orders.created",
        }),
      );
      expect(deliveredMessage?.traceId).toBeUndefined();
    });

    it("assigns a generated traceId to subscribers and rebroadcast when assign is enabled", () => {
      const originSocket = createMockSocket();
      const peerSocket = createMockSocket();
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", peerSocket],
      ]);
      const subscribers = new Map();
      const callback = jest.fn<GatewaySubscriberCallback>();
      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          subscribers,
          peerRebroadcastPolicy: "always",
          assignMessageTraceId: true,
          traceIdFactory: () => "generated-gateway-trace",
        }),
      );

      expect(callback).toHaveBeenCalledWith(
        expect.objectContaining({
          traceId: "generated-gateway-trace",
        }),
      );
      expect(peerSocket.send).toHaveBeenCalledWith(
        expect.stringContaining('"traceId":"generated-gateway-trace"'),
      );
    });

    it("preserves an existing traceId on subscribers and rebroadcast", () => {
      const originSocket = createMockSocket();
      const peerSocket = createMockSocket();
      const connectedClients = new Map<string, WebSocket>([
        ["client-a", originSocket],
        ["client-b", peerSocket],
      ]);
      const subscribers = new Map();
      const callback = jest.fn<GatewaySubscriberCallback>();
      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createHandleIncomingMessageInput({
          connectedClients,
          subscribers,
          peerRebroadcastPolicy: "always",
          assignMessageTraceId: true,
          traceIdFactory: () => "generated-gateway-trace",
          rawMessage: createValidGatewayRawMessage({
            traceId: "existing-gateway-trace",
          }),
        }),
      );

      expect(callback).toHaveBeenCalledWith(
        expect.objectContaining({
          traceId: "existing-gateway-trace",
        }),
      );
      expect(peerSocket.send).toHaveBeenCalledWith(
        expect.stringContaining('"traceId":"existing-gateway-trace"'),
      );
    });
  });
});
