import type { PeerRebroadcastPolicy } from "../typings/gatewayTypes.js";

// Default Values
export const DEFAULT_PEER_REBROADCAST_POLICY: PeerRebroadcastPolicy =
  "perMessage";

// Error Messages
export const GATEWAY_CONFIG_MUST_BE_AN_OBJECT =
  "The Event Gateway configurations must be an Object.";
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

// RabbitMQ Default Values
export const DEFAULT_DLX_NAME = "eventgateway-dlx";
export const DEFAULT_DLQ_NAME = "eventgateway-dlq";

// RabbitMQ Error Messages
export const RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY =
  "RabbitMQ connection closed unexpectedly.";
export const RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY =
  "RabbitMQ channel closed unexpectedly.";
export const RABBITMQ_CONNECTION_LOST = (retryTime: number) =>
  `RabbitMQ connection lost. Retrying in ${retryTime / 1000}s.`;
export const RABBITMQ_CONNECTION_RECOVERED =
  "RabbitMQ connection successfully recovered!";
