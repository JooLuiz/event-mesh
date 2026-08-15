import type { ValidationResponse } from "../../typing/types.js";
import { isObject } from "../../utils/shared.validations.js";
import {
  INVALID_OVERFLOW_POLICY,
  INVALID_DELIVERY_MODE,
  MESH_CONFIG_MUST_BE_AN_OBJECT,
  MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
} from "../constants/mesh.constants.js";

const validateOverflowPolicy = (
  overflowPolicy: unknown,
): ValidationResponse => {
  if (
    overflowPolicy !== "dropOldest" &&
    overflowPolicy !== "replaceNewest" &&
    overflowPolicy !== "rejectIncoming"
  ) {
    return { isValid: false, errorMessage: INVALID_OVERFLOW_POLICY };
  }

  return { isValid: true };
};

const validateDeliveryModes = (deliveryMode: unknown): ValidationResponse => {
  if (
    deliveryMode !== "synchronous" &&
    deliveryMode !== "sequential" &&
    deliveryMode !== "perTopic"
  ) {
    return { isValid: false, errorMessage: INVALID_DELIVERY_MODE };
  }

  return { isValid: true };
};

const validateEventMeshConfigs = (config: unknown): ValidationResponse => {
  if (config === undefined) return { isValid: true };

  if (!isObject(config)) {
    return { isValid: false, errorMessage: MESH_CONFIG_MUST_BE_AN_OBJECT };
  }

  if (config.deliveryMode !== undefined) {
    const deliveryModeValidationResp = validateDeliveryModes(
      config.deliveryMode,
    );
    if (!deliveryModeValidationResp.isValid) return deliveryModeValidationResp;
  }

  if (config.pendingMessagesOverflowPolicy !== undefined) {
    const overflowPolicyValidationResp = validateOverflowPolicy(
      config.pendingMessagesOverflowPolicy,
    );
    if (!overflowPolicyValidationResp.isValid)
      return overflowPolicyValidationResp;
  }

  if (config.deliverySchedulerConfig !== undefined) {
    if (!isObject(config.deliverySchedulerConfig)) {
      return {
        isValid: false,
        errorMessage: MESH_DELIVERY_SCHEDULE_CONFIG_MUST_BE_AN_OBJECT,
      };
    }

    if (config.deliverySchedulerConfig.localQueueOverflowPolicy !== undefined) {
      const deliveryModeValidationResp = validateOverflowPolicy(
        config.deliverySchedulerConfig.localQueueOverflowPolicy,
      );
      if (!deliveryModeValidationResp.isValid)
        return deliveryModeValidationResp;
    }
  }
  return { isValid: true };
};

export { validateEventMeshConfigs };
