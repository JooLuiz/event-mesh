import type { WebSocket } from "ws";
import type { EventMeshMessage, EventMeshPayload } from "../../typing/types.js";
import type {
  GatewayIncomingMessage,
  GatewaySubscriberCallback,
  HandleIncomingMessageInput,
} from "../typings/gatewayTypes.js";
import { validateIncomingMessage } from "../../utils/validations.js";
import { DEFAULT_INVALID_MESSAGE_ERROR } from "../../utils/constants.js";
import { getSubscribersToBeTriggered } from "../../utils/getSubscribers.js";

const sendGatewayError = (
  clientSocket: WebSocket,
  reason: string,
  payload: EventMeshPayload = {},
): void => {
  clientSocket.send(
    JSON.stringify({
      scope: "distributed",
      topic: "gateway",
      event: "gateway.error",
      payload: { reason, ...payload },
    }),
  );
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
  incomingMessage: GatewayIncomingMessage & { clientId: string },
): void => {
  const callbacks = getSubscribersToBeTriggered(subscribers, incomingMessage);

  if (!callbacks || callbacks.size === 0) {
    return;
  }

  callbacks.forEach((callback) => {
    callback(incomingMessage);
  });
};

export const handleIncomingMessage = (
  input: HandleIncomingMessageInput,
): void => {
  let stringedMessage;
  try {
    stringedMessage = input.rawMessage.toString();
  } catch {
    sendGatewayError(input.clientSocket, DEFAULT_INVALID_MESSAGE_ERROR);
    return;
  }
  const validationResp = validateIncomingMessage(stringedMessage);

  if (!validationResp.isValid) {
    sendGatewayError(input.clientSocket, validationResp.errorMessage);
    return;
  }

  const { typedMessage } = validationResp;

  rebroadcastToOtherClients(
    input.clientId,
    input.connectedClients,
    typedMessage,
  );

  notifyGatewaySubscribers(input.subscribers, {
    clientId: input.clientId,
    topic: typedMessage.topic,
    event: typedMessage.event,
    payload: typedMessage.payload,
  });
};
