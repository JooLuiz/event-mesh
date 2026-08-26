import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import type { GatewayConnectionContext } from "../typings/gatewayTypes.js";

export const createGatewayConnectionContext = (
  request: IncomingMessage,
): GatewayConnectionContext => {
  const host = request.headers.host ?? "localhost";
  const requestUrl = request.url ?? "/";
  return {
    url: new URL(requestUrl, `http://${host}`),
    origin: Array.isArray(request.headers.origin)
      ? request.headers.origin[0]
      : request.headers.origin,
    remoteAddress: request.socket.remoteAddress,
    headers: request.headers,
  };
};

export const rejectUnauthorizedUpgrade = (socket: Duplex): void => {
  socket.write(
    "HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
  );
  socket.destroy();
};
