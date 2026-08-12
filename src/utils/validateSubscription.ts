import type { ValidationResponse } from "../typing/types.js";
import { validateEvent, validateTopic } from "./shared.validations.js";

const validateSubscription = (
  topic: string,
  event: string,
): ValidationResponse => {
  const topicValidationResp = validateTopic(topic, false);

  if (!topicValidationResp.isValid) return topicValidationResp;

  const eventValidationResp = validateEvent(event, false);

  if (!eventValidationResp.isValid) return eventValidationResp;

  return { isValid: true };
};

export { validateSubscription };
