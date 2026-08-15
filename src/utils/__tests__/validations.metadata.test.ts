import { describe, expect, it } from "@jest/globals";
import {
  validateMessageFormat,
  validateMessageMetadata,
} from "../shared.validations.js";
import {
  DEFAULT_BROADCAST_TO_PEERS,
  GATEWAY_ORIGIN,
  INVALID_BROADCAST_TO_PEERS,
  INVALID_EVENT_ASTERISK_MESSAGE,
  INVALID_ORIGIN,
  INVALID_PAYLOAD,
  INVALID_SCOPE_MESSAGE,
  INVALID_TIMESTAMP,
  INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
  INVALID_TRACE_ID,
  MESH_ORIGIN,
} from "../../constants/shared.constants.js";

describe("validateMessageMetadata", () => {
  it("accepts valid origin only", () => {
    const result = validateMessageMetadata("mesh");
    expect(result.isValid).toBe(true);
  });

  it("rejects invalid origin", () => {
    const result = validateMessageMetadata("invalid");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_ORIGIN);
    }
  });

  it("accepts valid origin and broadcastToPeers", () => {
    const result = validateMessageMetadata("mesh", true);
    expect(result.isValid).toBe(true);
  });

  it("rejects invalid broadcastToPeers", () => {
    const result = validateMessageMetadata("mesh", "yes");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_BROADCAST_TO_PEERS);
    }
  });

  it("accepts valid origin and timestamp", () => {
    const result = validateMessageMetadata("gateway", undefined, 1000);
    expect(result.isValid).toBe(true);
  });

  it("rejects invalid timestamp", () => {
    const result = validateMessageMetadata("mesh", undefined, -5);
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TIMESTAMP);
    }
  });

  it("accepts full valid metadata", () => {
    const result = validateMessageMetadata("gateway", false, 999);
    expect(result.isValid).toBe(true);
  });

  it("accepts a valid traceId as the fourth argument", () => {
    const result = validateMessageMetadata(
      "mesh",
      false,
      1000,
      "client-trace-id",
    );
    expect(result.isValid).toBe(true);
  });

  it("rejects an empty traceId", () => {
    const result = validateMessageMetadata("mesh", false, 1000, "");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TRACE_ID);
    }
  });

  it("rejects a non-string traceId", () => {
    const result = validateMessageMetadata("mesh", false, 1000, 42);
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TRACE_ID);
    }
  });
});

describe("validateMessageFormat", () => {
  it("accepts a valid local message", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.topic).toBe("cart.item.added");
      expect(result.typedMessage.event).toBe("itemAdded");
      expect(result.typedMessage.origin).toBe("mesh");
    }
  });

  it("accepts a valid distributed message with gateway origin", () => {
    const result = validateMessageFormat(
      "distributed",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      GATEWAY_ORIGIN,
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.scope).toBe("distributed");
      expect(result.typedMessage.origin).toBe("gateway");
    }
  });

  it("applies default broadcastToPeers and timestamp when omitted", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.broadcastToPeers).toBe(
        DEFAULT_BROADCAST_TO_PEERS,
      );
      expect(typeof result.typedMessage.timestamp).toBe("number");
    }
  });

  it("preserves explicit broadcastToPeers and timestamp", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
      true,
      1234,
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.broadcastToPeers).toBe(true);
      expect(result.typedMessage.timestamp).toBe(1234);
    }
  });

  it("rejects invalid scope", () => {
    const result = validateMessageFormat(
      "invalid",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });

  it("rejects single-word wildcards (*) in published topics", () => {
    const result = validateMessageFormat(
      "local",
      "cart.*.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(
        INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
      );
    }
  });

  it("rejects multi-word wildcards (#) in published topics", () => {
    const result = validateMessageFormat(
      "local",
      "cart.#",
      "cartAction",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(
        INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
      );
    }
  });

  it("rejects invalid event with wildcard on messages", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "*",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_EVENT_ASTERISK_MESSAGE);
    }
  });

  it("rejects invalid payload", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      null,
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_PAYLOAD);
    }
  });

  it("rejects invalid origin", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      "invalid",
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_ORIGIN);
    }
  });

  it("rejects invalid broadcastToPeers", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
      "yes",
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_BROADCAST_TO_PEERS);
    }
  });

  it("rejects invalid timestamp", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
      false,
      -1,
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TIMESTAMP);
    }
  });

  it("omits traceId on the typed message when not provided", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.traceId).toBeUndefined();
    }
  });

  it("preserves an explicit traceId on the typed message", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
      false,
      1234,
      "explicit-trace-id",
    );
    expect(result.isValid).toBe(true);
    if (result.isValid) {
      expect(result.typedMessage.traceId).toBe("explicit-trace-id");
    }
  });

  it("rejects an invalid traceId", () => {
    const result = validateMessageFormat(
      "local",
      "cart.item.added",
      "itemAdded",
      { sku: "123" },
      MESH_ORIGIN,
      false,
      1234,
      "",
    );
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TRACE_ID);
    }
  });
});
