import type { GenericSubscribers } from "../typing/types.js";

const registerSubscriber = <T>(
  subscribers: GenericSubscribers<T>,
  topic: string,
  event: string,
  callback: T,
) => {
  let topicMap = subscribers.get(topic);
  if (!topicMap) {
    topicMap = new Map<string, Set<T>>();
    subscribers.set(topic, topicMap);
  }

  let callbacks = topicMap.get(event);
  if (!callbacks) {
    callbacks = new Set<T>();
    topicMap.set(event, callbacks);
  }

  callbacks.add(callback);

  return () => {
    if (!callbacks.has(callback) && callbacks.size === 0) return;
    callbacks.delete(callback);

    if (callbacks.size > 0) return;

    if (subscribers.get(topic) !== topicMap) return;
    topicMap.delete(event);

    if (topicMap.size === 0) {
      subscribers.delete(topic);
    }
  };
};

export { registerSubscriber };
