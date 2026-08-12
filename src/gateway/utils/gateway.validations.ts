import type { ValidationResponse } from "../../typing/types.js";
import { isObject } from "../../utils/shared.validations.js";
import {
  GATEWAY_CONFIG_MUST_BE_AN_OBJECT,
  INVALID_PEER_REBROADCAST_POLICY,
} from "../constants/gateway.constants.js";

const validatePeerRebroadcastPolicy = (
  peerRebroadcastPolicy: unknown,
): ValidationResponse => {
  if (
    peerRebroadcastPolicy !== "always" &&
    peerRebroadcastPolicy !== "never" &&
    peerRebroadcastPolicy !== "perMessage"
  ) {
    return { isValid: false, errorMessage: INVALID_PEER_REBROADCAST_POLICY };
  }

  return { isValid: true };
};

const validateEventGatewayConfigs = (config: unknown): ValidationResponse => {
  if (config === undefined) return { isValid: true };

  if (!isObject(config)) {
    return { isValid: false, errorMessage: GATEWAY_CONFIG_MUST_BE_AN_OBJECT };
  }

  if (config.peerRebroadcastPolicy !== undefined) {
    const peerRebroadcastPolicyValidationResp = validatePeerRebroadcastPolicy(
      config.peerRebroadcastPolicy,
    );
    if (!peerRebroadcastPolicyValidationResp.isValid)
      return peerRebroadcastPolicyValidationResp;
  }

  return { isValid: true };
};

export { validateEventGatewayConfigs };
