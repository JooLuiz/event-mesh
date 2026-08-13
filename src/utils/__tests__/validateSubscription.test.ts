import { describe, expect, it } from "@jest/globals";
import { validateSubscription } from "../validateSubscription.js";
import {
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_TOPIC_MESSAGE,
} from "../../constants/shared.constants.js";

describe("validateSubscription", () => {
  it("accepts valid topic and event", () => {
    const result = validateSubscription("orders.created", "orderCreated");
    expect(result.isValid).toBe(true);
  });

  it("accepts subscription wildcards", () => {
    const result = validateSubscription("orders.#", "*");
    expect(result.isValid).toBe(true);
  });

  it("rejects invalid topic", () => {
    const result = validateSubscription("", "orderCreated");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(INVALID_TOPIC_MESSAGE);
    }
  });

  it("rejects invalid event", () => {
    const result = validateSubscription("orders.created", "test*");
    expect(result.isValid).toBe(false);
    if (!result.isValid) {
      expect(result.errorMessage).toBe(
        INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
      );
    }
  });
});
