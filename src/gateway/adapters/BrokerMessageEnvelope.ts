import {
  isBoolean,
  isObject,
  isPositiveNumber,
  isValidString,
} from "../../utils/shared.validations.js";
import type {
  BrokerMessageEnvelope,
  GatewayIncomingMessageWithClientId,
} from "../typings/gatewayTypes.js";

export const createBrokerEnvelopeFromGatewayMessage = (
  incomingMessage: GatewayIncomingMessageWithClientId,
  bridgeSource: string,
): BrokerMessageEnvelope => {
  return {
    topic: incomingMessage.topic,
    event: incomingMessage.event,
    payload: incomingMessage.payload,
    timestamp: incomingMessage.timestamp,
    broadcastToPeers: incomingMessage.broadcastToPeers,
    origin: incomingMessage.origin,
    sourceClientId: incomingMessage.sourceClientId,
    traceId: incomingMessage.traceId,
    bridgeSource,
  };
};

export const parseBrokerEnvelope = (
  serializedEnvelope: string,
): BrokerMessageEnvelope | null => {
  let parsedEnvelope: unknown;
  try {
    parsedEnvelope = JSON.parse(serializedEnvelope);
  } catch {
    return null;
  }
  if (!isObject(parsedEnvelope)) {
    return null;
  }
  const {
    topic,
    event,
    payload,
    timestamp,
    broadcastToPeers,
    origin,
    sourceClientId,
    targetClientId,
    bridgeSource,
    traceId,
  } = parsedEnvelope;

  const hasValidCoreFields =
    isValidString(topic) &&
    isValidString(event) &&
    isObject(payload) &&
    isPositiveNumber(timestamp) &&
    isBoolean(broadcastToPeers) &&
    (origin === "mesh" || origin === "gateway") &&
    isValidString(bridgeSource);

  if (!hasValidCoreFields) return null;

  if (sourceClientId !== undefined && !isValidString(sourceClientId))
    return null;

  if (targetClientId !== undefined && !isValidString(targetClientId))
    return null;

  if (traceId !== undefined && !isValidString(traceId)) return null;

  return {
    topic,
    event,
    payload,
    timestamp,
    broadcastToPeers,
    origin,
    sourceClientId,
    targetClientId,
    bridgeSource,
    traceId,
  };
};
