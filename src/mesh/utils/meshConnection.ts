//WebSocket Connection Functions
import type {
  ConnectProps,
  ScheduleReconnectProps,
} from "../typings/meshTypes.js";

const connect = (props: ConnectProps): WebSocket | null => {
  if (props.closedManually) {
    return null;
  }

  //Do not establish connection if a connection is already established or being established
  if (
    props.websocket?.readyState === WebSocket.OPEN ||
    props.websocket?.readyState === WebSocket.CONNECTING
  ) {
    return null;
  }

  const websocket = new WebSocket(`${props.gatewayUrl}:${props.gatewayPort}`);

  websocket.onopen = () => {
    props.onOpen();
  };

  websocket.onmessage = (messageEvent: MessageEvent) => {
    props.onMessage(messageEvent);
  };

  websocket.onerror = () => {
    props.onError();
  };

  websocket.onclose = () => {
    props.onClose();
  };

  return websocket;
};

const scheduleReconnect = (props: ScheduleReconnectProps) => {
  if (props.closedManually || props.reconnectTimer) {
    return;
  }

  const reconnectDelay = Math.min(
    props.reconnectInitialDelayMs * 2 ** props.reconnectAttempt,
    props.reconnectMaxDelayMs,
  );

  props.onReconnectAttempt(reconnectDelay);
};

export { connect, scheduleReconnect };
