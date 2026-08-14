import { describe, expect, it, jest } from "@jest/globals";
import type { EventMeshMessage } from "../../typing/types.js";
import { handleMessageTraceId } from "../traceIdHandler.js";

function createTestMessage(
  overrides: Partial<EventMeshMessage> = {},
): EventMeshMessage {
  return {
    scope: "local",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

describe("handleMessageTraceId", () => {
  it("returns the same message when assignMessageTraceId is false", () => {
    const message = createTestMessage();
    const traceIdFactory = jest.fn(() => "generated-trace-id");

    const result = handleMessageTraceId(message, false, traceIdFactory);

    expect(result).toBe(message);
    expect(result.traceId).toBeUndefined();
    expect(traceIdFactory).not.toHaveBeenCalled();
  });

  it("assigns a traceId from the factory when missing and assign is enabled", () => {
    const message = createTestMessage();
    const traceIdFactory = jest.fn(() => "generated-trace-id");

    const result = handleMessageTraceId(message, true, traceIdFactory);

    expect(result).not.toBe(message);
    expect(result.traceId).toBe("generated-trace-id");
    expect(traceIdFactory).toHaveBeenCalledTimes(1);
  });

  it("preserves an existing traceId and does not call the factory", () => {
    const message = createTestMessage({ traceId: "existing-trace-id" });
    const traceIdFactory = jest.fn(() => "generated-trace-id");

    const result = handleMessageTraceId(message, true, traceIdFactory);

    expect(result).toBe(message);
    expect(result.traceId).toBe("existing-trace-id");
    expect(traceIdFactory).not.toHaveBeenCalled();
  });
});
