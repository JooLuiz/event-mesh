/**
 * Tests handshake-context construction and HTTP rejection for gateway connections.
 *
 * Role: Covers the security boundary before a WebSocket client is accepted.
 * Not in this file: Gateway upgrade orchestration and message authorization.
 * Key dependencies: Node HTTP request and stream socket shapes.
 * See also: src/gateway/utils/gatewayConnectionAuth.ts.
 */
import { describe, expect, it, jest } from "@jest/globals";
import type { IncomingMessage } from "node:http";
import type { Duplex } from "node:stream";
import {
  createGatewayConnectionContext,
  rejectUnauthorizedUpgrade,
} from "../gatewayConnectionAuth.js";

describe("gateway connection authentication utilities", () => {
  it("builds a connection context from the WebSocket upgrade request", () => {
    const request = {
      url: "/?ticket=one-time-ticket",
      headers: {
        host: "gateway.example.com",
        origin: ["https://app.example.com", "https://ignored.example.com"],
        cookie: "session=abc",
      },
      socket: { remoteAddress: "127.0.0.1" },
    } as unknown as IncomingMessage;

    const context = createGatewayConnectionContext(request);

    expect(context.url.toString()).toBe(
      "http://gateway.example.com/?ticket=one-time-ticket",
    );
    expect(context.origin).toBe("https://app.example.com");
    expect(context.remoteAddress).toBe("127.0.0.1");
    expect(context.headers.cookie).toBe("session=abc");
  });

  it("uses safe defaults when the upgrade request omits a host and URL", () => {
    const request = {
      headers: {},
      socket: { remoteAddress: undefined },
    } as unknown as IncomingMessage;

    const context = createGatewayConnectionContext(request);

    expect(context.url.toString()).toBe("http://localhost/");
    expect(context.origin).toBeUndefined();
    expect(context.remoteAddress).toBeUndefined();
  });

  it("writes an unauthorized response and destroys the raw upgrade socket", () => {
    const socket = {
      write: jest.fn(),
      destroy: jest.fn(),
    } as unknown as Duplex;

    rejectUnauthorizedUpgrade(socket);

    expect(socket.write).toHaveBeenCalledWith(
      "HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
    );
    expect(socket.destroy).toHaveBeenCalledTimes(1);
  });
});
