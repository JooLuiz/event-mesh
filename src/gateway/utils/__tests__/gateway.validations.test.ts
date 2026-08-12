import { describe, expect, it } from "@jest/globals";
import { validateEventGatewayConfigs } from "../gateway.validations.js";
import {
  GATEWAY_CONFIG_MUST_BE_AN_OBJECT,
  INVALID_PEER_REBROADCAST_POLICY,
} from "../../constants/gateway.constants.js";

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
      expect(result.errorMessage).toBe(GATEWAY_CONFIG_MUST_BE_AN_OBJECT);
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
