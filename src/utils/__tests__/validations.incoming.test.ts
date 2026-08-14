import { describe, expect, it } from "@jest/globals";
import { validateIncomingMessage } from "../shared.validations.js";
import { DEFAULT_INVALID_MESSAGE_ERROR, INVALID_SCOPE_MESSAGE, INVALID_TRACE_ID } from "../../constants/shared.constants.js";
import type { EventMeshMessage } from "../../typing/types.js";

describe("validateIncomingMessage", () => {
  it("accepts a valid incoming message", () => {
    const validMessage: EventMeshMessage = {
      scope: "local",
      topic: "topic",
      event: "event",
      payload: { ok: true },
      broadcastToPeers: false,
      timestamp: Date.now(),
      origin: "mesh",
    };

    const validationResp = validateIncomingMessage(
      JSON.stringify(validMessage),
    );
    expect(validationResp.isValid).toBe(true);
    if (validationResp.isValid) {
      expect(validationResp.typedMessage).toEqual(validMessage);
      expect(validationResp.typedMessage).toMatchObject({
        scope: "local",
        topic: "topic",
        event: "event",
        payload: { ok: true },
        broadcastToPeers: false,
        origin: "mesh",
      });
      expect(typeof validationResp.typedMessage.timestamp).toBe("number");
    }
  });

  it("delegates field validation errors from parsed JSON", () => {
    const validationResp = validateIncomingMessage(
      JSON.stringify({
        scope: "invalid",
        topic: "topic.valid",
        event: "event",
        payload: {},
        broadcastToPeers: false,
        timestamp: Date.now(),
        origin: "mesh",
      }),
    );
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });

  it("rejects undefined serialized as JSON", () => {
    const validationResp = validateIncomingMessage(
      JSON.stringify(undefined),
    );
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(DEFAULT_INVALID_MESSAGE_ERROR);
    }
  });

  it("rejects malformed JSON", () => {
    const validationResp = validateIncomingMessage("not-json{");
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(DEFAULT_INVALID_MESSAGE_ERROR);
    }
  });

  it("rejects parsed non-object array", () => {
    const validationResp = validateIncomingMessage("[]");
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(DEFAULT_INVALID_MESSAGE_ERROR);
    }
  });

  it("rejects parsed null", () => {
    const validationResp = validateIncomingMessage("null");
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(DEFAULT_INVALID_MESSAGE_ERROR);
    }
  });

  it("preserves traceId from a valid incoming message", () => {
    const validMessage: EventMeshMessage = {
      scope: "distributed",
      topic: "topic",
      event: "event",
      payload: { ok: true },
      broadcastToPeers: false,
      timestamp: Date.now(),
      origin: "mesh",
      traceId: "incoming-trace-id",
    };

    const validationResp = validateIncomingMessage(
      JSON.stringify(validMessage),
    );
    expect(validationResp.isValid).toBe(true);
    if (validationResp.isValid) {
      expect(validationResp.typedMessage.traceId).toBe("incoming-trace-id");
    }
  });

  it("rejects an incoming message with an invalid traceId", () => {
    const validationResp = validateIncomingMessage(
      JSON.stringify({
        scope: "local",
        topic: "topic",
        event: "event",
        payload: { ok: true },
        broadcastToPeers: false,
        timestamp: Date.now(),
        origin: "mesh",
        traceId: "",
      }),
    );
    expect(validationResp.isValid).toBe(false);
    if (!validationResp.isValid) {
      expect(validationResp.errorMessage).toBe(INVALID_TRACE_ID);
    }
  });
});
