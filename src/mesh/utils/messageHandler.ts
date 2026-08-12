import type { EventMeshMessage } from "../../typing/types.js";
import { DEFAULT_INVALID_MESSAGE_ERROR } from "../../constants/shared.constants.js";
import { getSubscribersToBeTriggered } from "../../utils/getSubscribers.js";
import {
  isValidString,
  validateIncomingMessage,
} from "../../utils/shared.validations.js";
import type {
  DeliveryScheduler,
  EventMeshSubscribers,
} from "../typings/meshTypes.js";
import { INCOMING_MESSAGE_ERROR } from "../constants/mesh.constants.js";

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
