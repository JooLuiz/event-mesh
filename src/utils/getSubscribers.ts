import type { BaseMessage, GenericSubscribers } from "../typing/types.js";
import { doesTopicPatternMatch } from "../utils/topicPatternMatcher.js";

const getSubscribersToBeTriggered = <T>(
  subscribers: GenericSubscribers<T>,
  message: BaseMessage,
): Set<T> => {
  const matchingCallbacks = new Set<T>();

  const { topic: publishedTopic, event: publishedEvent } = message;

  for (const subscriberTopicPattern of subscribers.keys()) {
    const topicMatches = doesTopicPatternMatch(
      subscriberTopicPattern,
      publishedTopic,
    );

    if (!topicMatches) continue;

    const subscribedEventMap = subscribers.get(subscriberTopicPattern);

    if (!subscribedEventMap) continue;

    for (const subscriberEventPattern of subscribedEventMap.keys()) {
      const eventMatches =
        subscriberEventPattern === publishedEvent ||
        subscriberEventPattern === "*";

      if (!eventMatches) continue;

      const registeredCallbacks = subscribedEventMap.get(
        subscriberEventPattern,
      );

      if (!registeredCallbacks) continue;

      registeredCallbacks.forEach((callback) =>
        matchingCallbacks.add(callback),
      );
    }
  }

  return matchingCallbacks;
};

export { getSubscribersToBeTriggered };
