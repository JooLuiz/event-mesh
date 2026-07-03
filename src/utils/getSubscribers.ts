import type { BaseMessage, GenericSubscribers } from "../typing/types.js";

const getSubscribersToBeTriggered = <T>(
  subscribers: GenericSubscribers<T>,
  message: BaseMessage,
): Set<T> => {
  const callbacks = new Set<T>();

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

export { getSubscribersToBeTriggered };
