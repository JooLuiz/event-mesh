import type {
  EventMeshBaseConfig,
  EventMeshMessage,
  GenericSubscribers,
} from "../../typing/types.js";

export interface EventMeshConfig extends EventMeshBaseConfig {
  enableWebSocket?: boolean;
}

export type EventMeshCallback = (message: EventMeshMessage) => void;

export type EventMeshSubscribers = GenericSubscribers<EventMeshCallback>;
