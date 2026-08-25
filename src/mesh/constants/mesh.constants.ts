import type {
  DeliveryMode,
  QueueOverflowPolicy,
} from "../typings/meshTypes.js";

// Default Values
export const DEFAULT_GATEWAY_URL = "ws://localhost";
export const DEFAULT_GATEWAY_PORT = 3002;
export const DEFAULT_RECONNECT_INITIAL_DELAY_MS = 500;
export const DEFAULT_RECONNECT_MAX_DELAY_MS = 5000;
export const DEFAULT_ENABLE_WEBSOCKET = true;
export const DEFAULT_PENDING_MESSAGES_MAX_SIZE = 2000;
export const DEFAULT_QUEUE_OVERFLOW_POLICY: QueueOverflowPolicy = "dropOldest";
export const DEFAULT_LOCAL_QUEUE_MAX_SIZE = 2000;
export const DEFAULT_DELIVERY_MODE: DeliveryMode = "synchronous";
export const DEFAULT_MAX_ITERATIONS_PER_TICK = 500;

// Error Messages
export const MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED =
  "Mesh WebSocket Client was not initialized properly, please try again.";
export const MESH_CONFIG_MUST_BE_AN_OBJECT =
  "The Event Mesh configurations must be an Object.";
export const MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT =
  "The Event Mesh Delivery Scheduler Configurations must be an Object.";
export const INCOMING_MESSAGE_ERROR = "EventMesh - incoming message error";
export const SUBSCRIBER_CALLBACK_ERROR =
  "EventMesh - subscriber callback error";
export const MESH_CONFIGURE_AFTER_INITIALIZATION =
  "EventMesh already initialized. Call configureMesh() before the first use.";
export const INVALID_OVERFLOW_POLICY =
  "The Overflow Policy must be either 'dropOldest', 'replaceNewest' or 'rejectIncoming'.";
export const INVALID_DELIVERY_MODE =
  "The Delivery Mode must be either 'synchronous', 'sequential' or 'perTopic'.";
export const INVALID_WHENCONNECTED_TIMEOUT =
  "whenConnected timeoutMs must be a positive finite number.";
export const SOCKET_ALREADY_CLOSED =
  "Event Mesh WebSocket client has been closed.";
export const MESH_DID_NOT_CONNECT = (timeoutMs: number) =>
  `Event Mesh did not connect within ${timeoutMs}ms.`;
export const SOCKET_CLOSED_BEFORE_CONNECTING =
  "Event Mesh WebSocket client was closed before connecting.";
export const REQUIRED_WHENCONNECTED_CONFIG =
  "whenConnected requires enableWebSocket to be true.";
