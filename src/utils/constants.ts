export const DEFAULT_GATEWAY_URL = "ws://localhost";
export const DEFAULT_GATEWAY_PORT = 3002;
export const DEFAULT_RECONNECT_INITIAL_DELAY_MS = 500;
export const DEFAULT_RECONNECT_MAX_DELAY_MS = 5000;
export const DEFAULT_ENABLE_WEBSOCKET = true;
export const DEFAULT_PENDING_MESSAGES_MAX_SIZE = 2000;

export const DEFAULT_INVALID_SUBSCRIPTION_ERROR =
  "This subscription is not valid, please fix it and try again";
export const DEFAULT_INVALID_MESSAGE_ERROR =
  "This message is not valid, please fix it and try again";
export const INVALID_SCOPE_MESSAGE =
  "Message Scope must be either 'local' or 'distributed'";
export const INVALID_TOPIC_MESSAGE = "Topics must be a valid string";
export const INVALID_TOPIC_MULTIPLE_COLON_MESSAGE =
  "Message Topic can have at max one ':' in it";
export const INVALID_TOPIC_ASTERISK_MESSAGE =
  "Message Topic can't have an asterisk (*) when publishing a message";
export const INVALID_TOPIC_MISSUSED_ASTERISK_MESSAGE =
  "Topics wildcards must be used alone not as substring ('*:123' is valid, 'cart:*' is valid, 'produc*:123' is invalid)";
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

export const INCOMING_MESSAGE_ERROR = "EventMesh - incoming message error";
export const SUBSCRIBER_CALLBACK_ERROR =
  "EventMesh - subscriber callback error";

// Mesh Specific Consts
export const MESH_CONFIGURE_AFTER_INITIALIZATION =
  "EventMesh already initialized. Call configureMesh() before the first use.";

// Gateway Specific Consts
export const EVENT_GATEWAY_ALREADY_STARTED =
  "Event Gateway already initialized";
export const GATEWAY_CONFIGURE_AFTER_INITIALIZATION =
  "EventGateway already initialized. Call configureGateway() before the first use.";
export const PORT_ALREADY_IN_USE = (port: number) =>
  `Port ${port} is already in use.`;
export const ERROR_IN_GATEWAY_MESSAGE = (clientId: string, error: string) =>
  `An error happened when processing a message in client ${clientId}. Error: ${error}`;
