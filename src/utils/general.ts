import {
  INVALID_TOPIC_MESSAGE,
  INVALID_TOPIC_MULTIPLE_COLON_MESSAGE,
  INVALID_TOPIC_ASTERISK_MESSAGE,
  INVALID_EVENT_MESSAGE,
  INVALID_EVENT_ASTERISK_MESSAGE,
  INVALID_SCOPE_MESSAGE,
  INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_TOPIC_MISSUSED_ASTERISK_MESSAGE,
} from "./constants.js";

const IsObject = (obj: unknown): boolean => {
  return typeof obj === "object" && obj !== null && !Array.isArray(obj);
};

const IsValidString = (str: unknown): boolean => {
  return typeof str === "string" && str.trim().length > 0;
};

const validateScope = (scope: unknown): EventMeshValidationResponse => {
  if (!IsValidString(scope) || (scope !== "local" && scope !== "distributed")) {
    return {
      isValid: false,
      errorMessage: INVALID_SCOPE_MESSAGE,
    };
  }

  return { isValid: true };
};

const validateTopic = (
  entireTopic: unknown,
  isMessage: boolean,
): EventMeshValidationResponse => {
  if (!IsValidString(entireTopic)) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_MESSAGE,
    };
  }

  const validStringTopic: string = String(entireTopic);

  if ((validStringTopic.match(/\:/g) ?? []).length > 1) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_MULTIPLE_COLON_MESSAGE,
    };
  }

  const [topic, id] = validStringTopic.split(":");
  const amountOfAsteriskInTopic = (topic.match(/\*/g) ?? []).length;
  const amountOfAsteriskInId =
    typeof id === "string" ? (id.match(/\*/g) ?? []).length : 0;

  if (isMessage && (amountOfAsteriskInTopic > 0 || amountOfAsteriskInId > 0)) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_ASTERISK_MESSAGE,
    };
  }

  if (
    (topic !== "*" && amountOfAsteriskInTopic > 0) ||
    (id !== "*" && amountOfAsteriskInId > 0)
  ) {
    return {
      isValid: false,
      errorMessage: INVALID_TOPIC_MISSUSED_ASTERISK_MESSAGE,
    };
  }

  return { isValid: true };
};

const validateEvent = (
  event: unknown,
  isMessage: boolean,
): EventMeshValidationResponse => {
  if (!IsValidString(event)) {
    return {
      isValid: false,
      errorMessage: INVALID_EVENT_MESSAGE,
    };
  }

  const validStringEvent: string = String(event);

  const amountOfAsterisk = (validStringEvent.match(/\*/g) ?? []).length;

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

export { IsObject, IsValidString, validateTopic, validateEvent, validateScope };
