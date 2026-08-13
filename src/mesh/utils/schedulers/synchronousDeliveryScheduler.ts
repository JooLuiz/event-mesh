import type {
  DeliveryScheduler,
  EventMeshCallback,
} from "../../typings/meshTypes.js";
import type { EventMeshMessage } from "../../../typing/types.js";
import { SUBSCRIBER_CALLBACK_ERROR } from "../../constants/mesh.constants.js";

class SynchronousDeliveryScheduler implements DeliveryScheduler {
  public scheduleDelivery = (
    message: EventMeshMessage,
    subscriberCallback: Set<EventMeshCallback>,
  ): void => {
    subscriberCallback.forEach((matchingCallback: EventMeshCallback) => {
      try {
        matchingCallback(message);
      } catch (callbackError) {
        console.error(SUBSCRIBER_CALLBACK_ERROR, callbackError);
      }
    });
  };

  public clear = (): void => {};
}

export { SynchronousDeliveryScheduler };
