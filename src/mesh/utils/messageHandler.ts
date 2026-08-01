import type {
  DeliveryScheduler,
  EventMeshMessage,
} from "../../typing/types.js";
import {
  DEFAULT_INVALID_MESSAGE_ERROR,
  INCOMING_MESSAGE_ERROR,
} from "../../utils/constants.js";
import { getSubscribersToBeTriggered } from "../../utils/getSubscribers.js";
import {
  isValidString,
  validateIncomingMessage,
} from "../../utils/validations.js";
import type { EventMeshSubscribers } from "../typings/meshTypes.js";

const triggerMessageToSubscribers = (
  message: EventMeshMessage,
  subscribers: EventMeshSubscribers,
  deliveryScheduler: DeliveryScheduler,
): void => {
  const matchingCallbacks = getSubscribersToBeTriggered(subscribers, message);

  if (!matchingCallbacks || matchingCallbacks.size === 0) {
    return;
  }

  deliveryScheduler.scheduleDelivery(message, matchingCallbacks);
};

const handleIncomingMessage = (
  rawData: string | ArrayBuffer | Blob,
  subscribers: EventMeshSubscribers,
  deliveryScheduler: DeliveryScheduler,
): void => {
  if (!isValidString(rawData)) {
    console.error(DEFAULT_INVALID_MESSAGE_ERROR, rawData);
    return;
  }

  try {
    const validatedMessage = validateIncomingMessage(rawData);

    if (!validatedMessage.isValid || !validatedMessage.typedMessage) {
      return;
    }

    triggerMessageToSubscribers(
      validatedMessage.typedMessage,
      subscribers,
      deliveryScheduler,
    );
  } catch (err) {
    console.error(INCOMING_MESSAGE_ERROR, err);
    return;
  }
};

export { handleIncomingMessage, triggerMessageToSubscribers };
