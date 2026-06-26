import type {
  EventMeshCallback,
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
} from "../typings/types.js";
import { DEFAULT_INVALID_MESSAGE_ERROR, INVALID_PAYLOAD } from "./constants.js";
import {
  IsObject,
  validateEvent,
  validateScope,
  validateTopic,
} from "./general.js";

// Utils
const getSubscribersToBeTriggered = (
  subscribers: EventMeshSubscribers,
  message: Omit<EventMeshMessage, "payload" | "scope">,
): Set<EventMeshCallback> => {
  const callbacks = new Set<EventMeshCallback>();

  const [topic, id] = message.topic.split(":");

  const { event } = message;

  for (const topicPattern of subscribers.keys()) {
    const [subTopic, subId] = topicPattern.split(":");
    const isValidTopic =
      (subTopic === topic || subTopic === "*") &&
      (subId === id || subId === "*");

    if (!isValidTopic) continue;

    const subscribedTopicMap = subscribers.get(topicPattern);

    if (!subscribedTopicMap) continue;

    for (const eventPattern of subscribedTopicMap.keys()) {
      const isValidEvent = eventPattern === event || eventPattern === "*";

      if (!isValidEvent) continue;

      const subscribedEventCallback = subscribedTopicMap.get(eventPattern);

      if (!subscribedEventCallback) continue;

      subscribedEventCallback.forEach((callback) => callbacks.add(callback));
    }
  }

  return callbacks;
};

// Validations
const validateIncomingMessage = (
  rawMessage: string,
): EventMeshValidationResponse => {
  try {
    const parsedMessage = JSON.parse(rawMessage);

    if (!IsObject(parsedMessage)) {
      return {
        isValid: false,
        errorMessage: DEFAULT_INVALID_MESSAGE_ERROR,
      };
    }

    const { scope, topic, event, payload } = parsedMessage;

    const messageValidationResp = validateMessageFormat(
      scope,
      topic,
      event,
      payload,
    );

    if (!messageValidationResp.isValid) {
      return messageValidationResp;
    }

    return { isValid: true, typedMessage: { scope, topic, event, payload } };
  } catch {
    return { isValid: false, errorMessage: DEFAULT_INVALID_MESSAGE_ERROR };
  }
};

const validateMessageFormat = (
  scope: EventMeshScope,
  topic: string,
  event: string,
  payload: EventMeshPayload,
): EventMeshValidationResponse => {
  const scopeValidationResp = validateScope(scope);

  if (!scopeValidationResp.isValid) return scopeValidationResp;

  const topicValidationResp = validateTopic(topic, true);

  if (!topicValidationResp.isValid) return topicValidationResp;

  const eventValidationResp = validateEvent(event, true);

  if (!eventValidationResp.isValid) return eventValidationResp;

  return validatePayload(payload);
};

const validatePayload = (payload: unknown): EventMeshValidationResponse => {
  const isObject = IsObject(payload);

  if (!isObject) {
    return { isValid: false, errorMessage: INVALID_PAYLOAD };
  }

  return { isValid: true };
};

export {
  validateMessageFormat,
  validatePayload,
  getSubscribersToBeTriggered,
  validateIncomingMessage,
};
