import type { EventMeshCallback } from "../typings/types.js";
import { validateTopic, validateEvent } from "./general.js";

const validateSubscription = (
  topic: string,
  event: string,
): EventMeshValidationResponse => {
  const topicValidationResp = validateTopic(topic, false);

  if (!topicValidationResp.isValid) return topicValidationResp;

  const eventValidationResp = validateEvent(event, false);

  if (!eventValidationResp.isValid) return eventValidationResp;

  return { isValid: true };
};

const registerSubscriber = (
  subscribers: EventMeshSubscribers,
  topic: string,
  event: string,
  callback: EventMeshCallback,
) => {
  let topicMap = subscribers.get(topic);
  if (!topicMap) {
    topicMap = new Map<string, Set<EventMeshCallback>>();
    subscribers.set(topic, topicMap);
  }

  let callbacks = topicMap.get(event);
  if (!callbacks) {
    callbacks = new Set<EventMeshCallback>();
    topicMap.set(event, callbacks);
  }

  callbacks.add(callback);

  return () => {
    callbacks.delete(callback);
    if (callbacks.size === 0) {
      topicMap.delete(event);
    }
    if (topicMap.size === 0) {
      subscribers.delete(topic);
    }
  };
};

export { validateSubscription, registerSubscriber };
