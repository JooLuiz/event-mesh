import type {
  DeliveryMode,
  DeliverySchedulerConfig,
} from "../../../typing/types.js";
import { PerTopicDeliveryScheduler } from "./perTopicDeliveryScheduler.js";
import { SequentialDeliveryScheduler } from "./sequentialDeliveryScheduler.js";
import { SynchronousDeliveryScheduler } from "./synchronousDeliveryScheduler.js";

const createDeliveryScheduler = (
  deliveryMode: DeliveryMode,
  schedulerConfig?: DeliverySchedulerConfig,
) => {
  switch (deliveryMode) {
    case "sequential":
      return new SequentialDeliveryScheduler(schedulerConfig);
    case "perTopic":
      return new PerTopicDeliveryScheduler(schedulerConfig);
    case "synchronous":
    default:
      return new SynchronousDeliveryScheduler();
  }
};

export { createDeliveryScheduler };
