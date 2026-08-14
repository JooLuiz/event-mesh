import type { WebSocket } from "ws";
import type {
  EventMeshMessage,
  GenericSubscribers,
} from "../../typing/types.js";
import type {
  GatewayIncomingMessageWithClientId,
  GatewaySubscriberCallback,
  GatewaySubscriberErrorContext,
  HandleIncomingMessageInput,
  PeerRebroadcastPolicy,
} from "../typings/gatewayTypes.js";
import { validateIncomingMessage } from "../../utils/shared.validations.js";
import { getSubscribersToBeTriggered } from "../../utils/getSubscribers.js";
import {
  ERROR_IN_GATEWAY_MESSAGE,
  GATEWAY_SUBSCRIBER_ERROR,
} from "../constants/gateway.constants.js";
import { handleMessageTraceId } from "../../utils/traceIdHandler.js";

const reportMessageError = (
  handleMessageError: ((error: unknown) => void) | undefined,
  clientId: string,
  error: unknown,
) => {
  if (handleMessageError) {
    handleMessageError(error);
    return;
  }
  console.error(ERROR_IN_GATEWAY_MESSAGE(clientId, error));
};

const reportSubscriberError = (
  handleSubscriberError:
    | ((context: Omit<GatewaySubscriberErrorContext, "sourceClientId">) => void)
    | undefined,
  incomingMessage: GatewayIncomingMessageWithClientId,
  subscriberError: unknown,
) => {
  if (handleSubscriberError) {
    handleSubscriberError({
      topic: incomingMessage.topic,
      event: incomingMessage.event,
      error: subscriberError,
    });
    return;
  }
  console.error(GATEWAY_SUBSCRIBER_ERROR, subscriberError);
};

const shouldRebroadcastToOtherClients = (
  peerRebroadcastPolicy: PeerRebroadcastPolicy,
  incomingMessage: EventMeshMessage,
): boolean => {
  if (peerRebroadcastPolicy === "never") return false;
  if (peerRebroadcastPolicy === "always") return true;
  return incomingMessage.broadcastToPeers === true;
};

const rebroadcastToOtherClients = (
  originClientId: string,
  connectedClients: Map<string, WebSocket>,
  eventMeshMessage: EventMeshMessage,
): void => {
  const serializedMessage = JSON.stringify(eventMeshMessage);
  connectedClients.forEach((peerSocket, peerId) => {
    if (peerId === originClientId) return;
    if (peerSocket.readyState !== peerSocket.OPEN) return;
    peerSocket.send(serializedMessage);
  });
};

const notifyGatewaySubscribers = (
  subscribers: GenericSubscribers<GatewaySubscriberCallback>,
  incomingMessage: GatewayIncomingMessageWithClientId,
  handleSubscriberError?: (
    context: Omit<GatewaySubscriberErrorContext, "sourceClientId">,
  ) => void,
): void => {
  const callbacks = getSubscribersToBeTriggered(subscribers, incomingMessage);

  if (!callbacks || callbacks.size === 0) {
    return;
  }

  callbacks.forEach((subscriberCallback) => {
    try {
      const callbackResult = subscriberCallback(incomingMessage);
      const isPromiseResult = callbackResult instanceof Promise;
      if (isPromiseResult) {
        callbackResult.catch((asyncCallbackError: unknown) => {
          reportSubscriberError(
            handleSubscriberError,
            incomingMessage,
            asyncCallbackError,
          );
        });
      }
    } catch (syncCallbackError) {
      reportSubscriberError(
        handleSubscriberError,
        incomingMessage,
        syncCallbackError,
      );
    }
  });
};

export const handleIncomingMessage = (
  input: HandleIncomingMessageInput,
): void => {
  let stringedMessage;
  try {
    stringedMessage = input.rawMessage.toString();
  } catch (error) {
    reportMessageError(input.handleMessageError, input.sourceClientId, error);
    return;
  }
  const validationResp = validateIncomingMessage(stringedMessage);

  if (!validationResp.isValid) {
    reportMessageError(
      input.handleMessageError,
      input.sourceClientId,
      new Error(validationResp.errorMessage),
    );
    return;
  }

  const { typedMessage: validatedMessage } = validationResp;

  const typedMessage = handleMessageTraceId(
    validatedMessage,
    input.assignMessageTraceId,
    input.traceIdFactory,
  );

  const shouldRebroadcast = shouldRebroadcastToOtherClients(
    input.peerRebroadcastPolicy,
    typedMessage,
  );

  if (shouldRebroadcast) {
    rebroadcastToOtherClients(
      input.sourceClientId,
      input.connectedClients,
      typedMessage,
    );
  }

  const {
    topic,
    event,
    payload,
    origin,
    broadcastToPeers,
    timestamp,
    traceId,
  } = typedMessage;

  notifyGatewaySubscribers(
    input.subscribers,
    {
      sourceClientId: input.sourceClientId,
      topic,
      event,
      payload,
      origin,
      broadcastToPeers,
      timestamp,
      traceId,
    },
    input.handleSubscriberError,
  );
};
