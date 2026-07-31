//General Validations
import type {
  EventMeshMessage,
  ValidationResponse,
  ValidationResponseWithTypedMessage,
} from "../typing/types.js";
import {
  DEFAULT_INVALID_MESSAGE_ERROR,
  INVALID_EVENT_ASTERISK_MESSAGE,
  INVALID_EVENT_MESSAGE,
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
  INVALID_PAYLOAD,
  INVALID_SCOPE_MESSAGE,
  INVALID_TOPIC_EMPTY_WORD_MESSAGE,
  INVALID_TOPIC_MESSAGE,
  INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE,
  INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
  TOPIC_WILDCARD_REGEX,
  TOPIC_WORD_SEPARATOR,
} from "./constants.js";

const isObject = (obj: unknown): obj is Record<string, unknown> => {
  return typeof obj === "object" && obj !== null && !Array.isArray(obj);
};

const isValidString = (str: unknown): str is string => {
  return typeof str === "string" && str.trim().length > 0;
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

const validateMessageFormat = (
  scope: unknown,
  topic: unknown,
  event: unknown,
  payload: unknown,
): ValidationResponseWithTypedMessage => {
  const scopeValidationResp = validateScope(scope);

  if (!scopeValidationResp.isValid) return scopeValidationResp;

  const topicValidationResp = validateTopic(topic, true);

  if (!topicValidationResp.isValid) return topicValidationResp;

  const eventValidationResp = validateEvent(event, true);

  if (!eventValidationResp.isValid) return eventValidationResp;

  const payloadValidationResp = validatePayload(payload);
  if (!payloadValidationResp.isValid) return payloadValidationResp;

  const typedMessage: EventMeshMessage = {
    scope,
    topic,
    event,
    payload,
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

    return { isValid: true, typedMessage: messageValidationResp.typedMessage };
  } catch {
    return { isValid: false, errorMessage: DEFAULT_INVALID_MESSAGE_ERROR };
  }
};

export {
  validateIncomingMessage,
  validateTopic,
  validateScope,
  validateEvent,
  validateMessageFormat,
  isValidString,
};
