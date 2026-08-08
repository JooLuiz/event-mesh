//General Validations
import type {
  EventMeshMessage,
  ValidationResponse,
  ValidationResponseWithTypedMessage,
} from "../typing/types.js";
import {
  DEFAULT_BROADCAST_TO_PEERS,
  DEFAULT_INVALID_MESSAGE_ERROR,
  INVALID_BROADCAST_TO_PEERS,
  INVALID_DELIVERY_MODE,
  INVALID_EVENT_ASTERISK_MESSAGE,
  INVALID_EVENT_MESSAGE,
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
  INVALID_ORIGIN,
  INVALID_OVERFLOW_POLICY,
  INVALID_PAYLOAD,
  INVALID_PEER_REBROADCAST_POLICY,
  INVALID_SCOPE_MESSAGE,
  INVALID_TIMESTAMP,
  INVALID_TOPIC_EMPTY_WORD_MESSAGE,
  INVALID_TOPIC_MESSAGE,
  INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE,
  INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
  MESH_CONFIG_MUST_BE_AN_OBJECT,
  MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
  TOPIC_WILDCARD_REGEX,
  TOPIC_WORD_SEPARATOR,
} from "./constants.js";

const isObject = (obj: unknown): obj is Record<string, unknown> => {
  return typeof obj === "object" && obj !== null && !Array.isArray(obj);
};

const isValidString = (str: unknown): str is string => {
  return typeof str === "string" && str.trim().length > 0;
};

const isPositiveNumber = (value: unknown): value is number => {
  return typeof value === "number" && Number.isFinite(value) && value > 0;
};

const isBoolean = (value: unknown): value is boolean => {
  return typeof value === "boolean";
};

//Message Validations

const validateScope = (scope: unknown): ValidationResponse => {
  if (!isValidString(scope) || (scope !== "local" && scope !== "distributed")) {
    return {
      isValid: false,
      errorMessage: INVALID_SCOPE_MESSAGE,
    };
  }

  return { isValid: true };
};

const validateTopic = (
  topicInput: unknown,
  isMessage: boolean,
): ValidationResponse => {
  if (!isValidString(topicInput)) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_MESSAGE,
    };
  }

  const topicWords = topicInput.split(TOPIC_WORD_SEPARATOR);
  const hasEmptyWord = topicWords.some((topicWord) => topicWord.length === 0);

  if (hasEmptyWord) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_EMPTY_WORD_MESSAGE,
    };
  }

  if (isMessage) {
    const hasAnyWildcards = topicWords.some((topicWord) =>
      TOPIC_WILDCARD_REGEX.test(topicWord),
    );

    if (hasAnyWildcards) {
      return {
        isValid: false,
        errorMessage: INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
      };
    }
  }

  for (const topicWord of topicWords) {
    const isEntireWordWildcard = topicWord === "*" || topicWord === "#";
    if (isEntireWordWildcard) continue;

    const hasEmbeddedWildcard = TOPIC_WILDCARD_REGEX.test(topicWord);
    if (hasEmbeddedWildcard) {
      return {
        isValid: false,
        errorMessage: INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE,
      };
    }
  }

  return { isValid: true };
};

const validateEvent = (
  event: unknown,
  isMessage: boolean,
): ValidationResponse => {
  if (!isValidString(event)) {
    return {
      isValid: false,
      errorMessage: INVALID_EVENT_MESSAGE,
    };
  }

  const amountOfAsterisk = (event.match(/\*/g) ?? []).length;

  if (isMessage && amountOfAsterisk !== 0) {
    return {
      isValid: false,
      errorMessage: INVALID_EVENT_ASTERISK_MESSAGE,
    };
  }

  if (amountOfAsterisk > 1) {
    return {
      isValid: false,
      errorMessage: INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
    };
  }

  if (event !== "*" && amountOfAsterisk === 1) {
    return {
      isValid: false,
      errorMessage: INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
    };
  }

  return { isValid: true };
};

const validatePayload = (payload: unknown): ValidationResponse => {
  const isValidObject = isObject(payload);

  if (!isValidObject) {
    return { isValid: false, errorMessage: INVALID_PAYLOAD };
  }

  return { isValid: true };
};

const validateOrigin = (origin: unknown): ValidationResponse => {
  if (origin !== "gateway" && origin !== "mesh") {
    return { isValid: false, errorMessage: INVALID_ORIGIN };
  }

  return { isValid: true };
};

const validateBroadcastToPeers = (
  broadcastToPeers: unknown,
): ValidationResponse => {
  if (!isBoolean(broadcastToPeers)) {
    return { isValid: false, errorMessage: INVALID_BROADCAST_TO_PEERS };
  }

  return { isValid: true };
};

const validateTimestamp = (timestamp: unknown): ValidationResponse => {
  const isValidTimestamp = isPositiveNumber(timestamp);

  if (!isValidTimestamp) {
    return { isValid: false, errorMessage: INVALID_TIMESTAMP };
  }

  return { isValid: true };
};

const validateMessageMetadata = (
  origin: unknown,
  broadcastToPeers?: unknown,
  timestamp?: unknown,
): ValidationResponse => {
  const originResp = validateOrigin(origin);
  if (!originResp.isValid) return originResp;

  if (broadcastToPeers !== undefined) {
    const broadcastToPeersResp = validateBroadcastToPeers(broadcastToPeers);
    if (!broadcastToPeersResp.isValid) return broadcastToPeersResp;
  }

  if (timestamp !== undefined) {
    const timestampResp = validateTimestamp(timestamp);
    if (!timestampResp.isValid) return timestampResp;
  }

  return { isValid: true };
};

const validateMessageFormat = (
  scope: unknown,
  topic: unknown,
  event: unknown,
  payload: unknown,
  origin: unknown,
  broadcastToPeers?: unknown,
  timestamp?: unknown,
): ValidationResponseWithTypedMessage => {
  const scopeValidationResp = validateScope(scope);

  if (!scopeValidationResp.isValid) return scopeValidationResp;

  const topicValidationResp = validateTopic(topic, true);

  if (!topicValidationResp.isValid) return topicValidationResp;

  const eventValidationResp = validateEvent(event, true);

  if (!eventValidationResp.isValid) return eventValidationResp;

  const payloadValidationResp = validatePayload(payload);
  if (!payloadValidationResp.isValid) return payloadValidationResp;

  const validateMetadataResp = validateMessageMetadata(
    origin,
    broadcastToPeers,
    timestamp,
  );
  if (!validateMetadataResp.isValid) return validateMetadataResp;

  const normalizedBroadcastToPeers =
    broadcastToPeers === undefined
      ? DEFAULT_BROADCAST_TO_PEERS
      : (broadcastToPeers as boolean);
  const normalizedTimestamp =
    timestamp === undefined ? Date.now() : (timestamp as number);

  const typedMessage: EventMeshMessage = {
    scope,
    topic,
    event,
    payload,
    broadcastToPeers: normalizedBroadcastToPeers,
    timestamp: normalizedTimestamp,
    origin,
  } as EventMeshMessage;

  return { isValid: true, typedMessage };
};

const validateIncomingMessage = (
  rawMessage: string,
): ValidationResponseWithTypedMessage => {
  try {
    const parsedMessage = JSON.parse(rawMessage);

    if (!isObject(parsedMessage)) {
      return {
        isValid: false,
        errorMessage: DEFAULT_INVALID_MESSAGE_ERROR,
      };
    }

    const {
      scope,
      topic,
      event,
      payload,
      origin,
      broadcastToPeers,
      timestamp,
    } = parsedMessage;

    const messageValidationResp = validateMessageFormat(
      scope,
      topic,
      event,
      payload,
      origin,
      broadcastToPeers,
      timestamp,
    );

    if (!messageValidationResp.isValid) {
      return messageValidationResp;
    }

    return { isValid: true, typedMessage: messageValidationResp.typedMessage };
  } catch {
    return { isValid: false, errorMessage: DEFAULT_INVALID_MESSAGE_ERROR };
  }
};

const validateOverflowPolicy = (
  overflowPolicy: unknown,
): ValidationResponse => {
  if (
    overflowPolicy !== "dropOldest" &&
    overflowPolicy !== "dropNewest" &&
    overflowPolicy !== "rejectIncoming"
  ) {
    return { isValid: false, errorMessage: INVALID_OVERFLOW_POLICY };
  }

  return { isValid: true };
};

const validateDeliveryModes = (deliveryMode: unknown): ValidationResponse => {
  if (
    deliveryMode !== "synchronous" &&
    deliveryMode !== "sequential" &&
    deliveryMode !== "perTopic"
  ) {
    return { isValid: false, errorMessage: INVALID_DELIVERY_MODE };
  }

  return { isValid: true };
};

const validateEventMeshConfigs = (config: unknown): ValidationResponse => {
  if (config === undefined) return { isValid: true };

  if (!isObject(config)) {
    return { isValid: false, errorMessage: MESH_CONFIG_MUST_BE_AN_OBJECT };
  }

  if (config.deliveryMode !== undefined) {
    const deliveryModeValidationResp = validateDeliveryModes(
      config.deliveryMode,
    );
    if (!deliveryModeValidationResp.isValid) return deliveryModeValidationResp;
  }

  if (config.pendingMessagesOverflowPolicy !== undefined) {
    const overflowPolicyValidationResp = validateOverflowPolicy(
      config.pendingMessagesOverflowPolicy,
    );
    if (!overflowPolicyValidationResp.isValid)
      return overflowPolicyValidationResp;
  }

  if (config.deliverySchedulerConfig !== undefined) {
    if (!isObject(config.deliverySchedulerConfig)) {
      return {
        isValid: false,
        errorMessage: MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
      };
    }

    if (config.deliverySchedulerConfig.localQueueOverflowPolicy !== undefined) {
      const deliveryModeValidationResp = validateOverflowPolicy(
        config.deliverySchedulerConfig.localQueueOverflowPolicy,
      );
      if (!deliveryModeValidationResp.isValid)
        return deliveryModeValidationResp;
    }
  }
  return { isValid: true };
};

const validatePeerRebroadcastPolicy = (
  peerRebroadcastPolicy: unknown,
): ValidationResponse => {
  if (
    peerRebroadcastPolicy !== "always" &&
    peerRebroadcastPolicy !== "never" &&
    peerRebroadcastPolicy !== "perMessage"
  ) {
    return { isValid: false, errorMessage: INVALID_PEER_REBROADCAST_POLICY };
  }

  return { isValid: true };
};

const validateEventGatewayConfigs = (config: unknown): ValidationResponse => {
  if (config === undefined) return { isValid: true };

  if (!isObject(config)) {
    return { isValid: false, errorMessage: MESH_CONFIG_MUST_BE_AN_OBJECT };
  }

  if (config.peerRebroadcastPolicy !== undefined) {
    const peerRebroadcastPolicyValidationResp = validatePeerRebroadcastPolicy(
      config.peerRebroadcastPolicy,
    );
    if (!peerRebroadcastPolicyValidationResp.isValid)
      return peerRebroadcastPolicyValidationResp;
  }

  return { isValid: true };
};

export {
  validateIncomingMessage,
  validateTopic,
  validateScope,
  validateEvent,
  validateMessageFormat,
  validateMessageMetadata,
  isObject,
  isValidString,
  isPositiveNumber,
  isBoolean,
  validateEventMeshConfigs,
  validateEventGatewayConfigs,
};
