import { describe, expect, it } from "@jest/globals";
import {
  validateEventGatewayConfigs,
  validateEventMeshConfigs,
} from "../validations.js";
import {
  INVALID_DELIVERY_MODE,
  INVALID_OVERFLOW_POLICY,
  INVALID_PEER_REBROADCAST_POLICY,
  MESH_CONFIG_MUST_BE_AN_OBJECT,
  MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
} from "../constants.js";

describe("validateEventMeshConfigs", () => {
  it("accepts undefined config", () => {
    expect(validateEventMeshConfigs(undefined).isValid).toBe(true);
  });

  it("accepts empty object config", () => {
    expect(validateEventMeshConfigs({}).isValid).toBe(true);
  });

  it.each(["synchronous", "sequential", "perTopic"] as const)(
    "accepts valid deliveryMode %s",
    (deliveryMode) => {
      expect(validateEventMeshConfigs({ deliveryMode }).isValid).toBe(true);
    },
  );

  it.each(["dropOldest", "dropNewest", "rejectIncoming"] as const)(
    "accepts valid pendingMessagesOverflowPolicy %s",
    (pendingMessagesOverflowPolicy) => {
      expect(
        validateEventMeshConfigs({ pendingMessagesOverflowPolicy }).isValid,
      ).toBe(true);
    },
  );

  it("accepts valid deliverySchedulerConfig", () => {
    const result = validateEventMeshConfigs({
      deliverySchedulerConfig: { localQueueOverflowPolicy: "dropNewest" },
    });
    expect(result.isValid).toBe(true);
  });

  it("accepts deliverySchedulerConfig without localQueueOverflowPolicy", () => {
    const result = validateEventMeshConfigs({
      deliverySchedulerConfig: {},
    });
    expect(result.isValid).toBe(true);
  });

  it("rejects non-object config", () => {
    const result = validateEventMeshConfigs("not-an-object");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(MESH_CONFIG_MUST_BE_AN_OBJECT);
    }
  });

  it("rejects invalid deliveryMode", () => {
    const result = validateEventMeshConfigs({ deliveryMode: "invalid" });
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_DELIVERY_MODE);
    }
  });

  it("rejects invalid pendingMessagesOverflowPolicy", () => {
    const result = validateEventMeshConfigs({
      pendingMessagesOverflowPolicy: "invalid",
    });
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_OVERFLOW_POLICY);
    }
  });

  it("rejects non-object deliverySchedulerConfig", () => {
    const result = validateEventMeshConfigs({
      deliverySchedulerConfig: "invalid",
    });
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(
        MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
      );
    }
  });

  it("rejects invalid localQueueOverflowPolicy", () => {
    const result = validateEventMeshConfigs({
      deliverySchedulerConfig: { localQueueOverflowPolicy: "invalid" },
    });
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_OVERFLOW_POLICY);
    }
  });
});

describe("validateEventGatewayConfigs", () => {
  it("accepts undefined config", () => {
    expect(validateEventGatewayConfigs(undefined).isValid).toBe(true);
  });

  it("accepts empty object config", () => {
    expect(validateEventGatewayConfigs({}).isValid).toBe(true);
  });

  it.each(["always", "never", "perMessage"] as const)(
    "accepts valid peerRebroadcastPolicy %s",
    (peerRebroadcastPolicy) => {
      expect(
        validateEventGatewayConfigs({ peerRebroadcastPolicy }).isValid,
      ).toBe(true);
    },
  );

  it("rejects non-object config", () => {
    const result = validateEventGatewayConfigs(123);
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(MESH_CONFIG_MUST_BE_AN_OBJECT);
    }
  });

  it("rejects invalid peerRebroadcastPolicy", () => {
    const result = validateEventGatewayConfigs({
      peerRebroadcastPolicy: "invalid",
    });
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_PEER_REBROADCAST_POLICY);
    }
  });
});
