import type {
  QueueOverflowPolicy,
  DeliveryMode,
} from "../mesh/typings/meshTypes.js";

import type { PeerRebroadcastPolicy } from "../gateway/typings/gatewayTypes.js";
import type { MessageOrigin } from "../typing/types.js";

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
export const DEFAULT_BROADCAST_TO_PEERS = false;
export const DEFAULT_PEER_REBROADCAST_POLICY: PeerRebroadcastPolicy =
  "perMessage";
export const TOPIC_WORD_SEPARATOR = ".";
export const SINGLE_WORD_WILDCARD = "*";
export const MULTI_WORD_WILDCARD = "#";
export const TOPIC_WILDCARD_REGEX = /[*#]/;
export const MESH_ORIGIN: MessageOrigin = "mesh";
export const GATEWAY_ORIGIN: MessageOrigin = "gateway";

// Default Shared Error Messages
export const DEFAULT_INVALID_SUBSCRIPTION_ERROR =
  "This subscription is not valid, please fix it and try again";
export const DEFAULT_INVALID_MESSAGE_ERROR =
  "This message is not valid, please fix it and try again";
export const INVALID_SCOPE_MESSAGE =
  "Message Scope must be either 'local' or 'distributed'";
export const INVALID_TOPIC_MESSAGE = "Topics must be a valid string";
export const INVALID_TOPIC_EMPTY_WORD_MESSAGE =
  "Topic words (separated by '.') cannot be empty. Check for leading, trailing or duplicated dots.";
export const INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE =
  "Message Topic can't contain wildcards ('*' or '#') when publishing a message";
export const INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE =
  "Topic wildcards must be an entire word ('cart.*.edit' is valid, 'cart.#' is valid, 'car*.edit' is invalid)";
export const INVALID_EVENT_MESSAGE = "Events must be a valid string";
export const INVALID_EVENT_ASTERISK_MESSAGE =
  "Message Event can't have an asterisk (*) when publishing a message";
export const INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE =
  "Events can't have more than one asterisk (*)";
export const INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE =
  "Events wildcards must be used alone not as substring ('*' is valid, 'edited' is valid, 'edit*' is invalid)";
export const INVALID_PAYLOAD = "Payload must be a Record<string, unknown>.";
export const MESH_WEBSOCKET_CLIENT_NOT_INITIALIZED =
  "Mesh WebSocket Client was not initialized properly, please try again.";
export const INVALID_BROADCAST_TO_PEERS =
  "Property 'broadcastToPeers' must be a boolean.";
export const INVALID_TIMESTAMP =
  "Property 'timestamp' must be a positive number.";
export const INVALID_ORIGIN =
  "Property 'origin' must be either 'mesh' or 'gateway'.";

// EventMesh Specific Error Messages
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
  "The Overflow Policy must be either 'dropOldest', 'dropNewest' or 'rejectIncoming'.";
export const INVALID_DELIVERY_MODE =
  "The Delivery Mode must be either 'synchronous', 'sequential' or 'perTopic'.";

// EventGateway Specific Error Messages
export const EVENT_GATEWAY_ALREADY_STARTED =
  "Event Gateway already initialized";
export const GATEWAY_CONFIGURE_AFTER_INITIALIZATION =
  "EventGateway already initialized. Call configureGateway() before the first use.";
export const PORT_ALREADY_IN_USE = (port: number) =>
  `Port ${port} is already in use.`;
export const ERROR_IN_GATEWAY_MESSAGE = (clientId: string, error: unknown) =>
  `An error happened when processing a message in client ${clientId}. Error: ${error}`;
export const GATEWAY_SUBSCRIBER_ERROR =
  "EventGateway - subscriber callback error";
export const INVALID_PEER_REBROADCAST_POLICY =
  "The Peer Rebroadcast Policy must be either 'always', 'never' or 'perMessage'.";
export const BRIDGED_SOURCE_MUST_NOT_BE_EMPTY =
  "bridgeSource must be a non-empty string.";
export const RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY =
  "RabbitMQ connection closed unexpectedly.";
export const RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY =
  "RabbitMQ channel closed unexpectedly.";
export const RABBITMQ_CONNECTION_LOST = (retryTime: number) =>
  `RabbitMQ connection lost. Retrying in ${retryTime / 1000}s.`;
export const RABBITMQ_CONNECTION_RECOVERED =
  "RabbitMQ connection successfully recovered!";
export const DEFAULT_DLX_NAME = "eventgateway-dlx";
export const DEFAULT_DLQ_NAME = "eventgateway-dlq";
