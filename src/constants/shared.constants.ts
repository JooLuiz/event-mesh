import type { MessageOrigin } from "../typing/types.js";

// Default Values
export const DEFAULT_BROADCAST_TO_PEERS = false;
export const TOPIC_WORD_SEPARATOR = ".";
export const SINGLE_WORD_WILDCARD = "*";
export const MULTI_WORD_WILDCARD = "#";
export const TOPIC_WILDCARD_REGEX = /[*#]/;
export const MESH_ORIGIN: MessageOrigin = "mesh";
export const GATEWAY_ORIGIN: MessageOrigin = "gateway";

// Error Messages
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
export const INVALID_BROADCAST_TO_PEERS =
  "Property 'broadcastToPeers' must be a boolean.";
export const INVALID_TIMESTAMP =
  "Property 'timestamp' must be a positive number.";
export const INVALID_ORIGIN =
  "Property 'origin' must be either 'mesh' or 'gateway'.";
export const INVALID_TRACE_ID = "Property 'traceId' must be a valid string";
