import { describe, expect, it } from "@jest/globals";
import {
  validateEvent,
  validateScope,
  validateTopic,
} from "../shared.validations.js";
import {
  INVALID_EVENT_ASTERISK_MESSAGE,
  INVALID_EVENT_MESSAGE,
  INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
  INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
  INVALID_SCOPE_MESSAGE,
  INVALID_TOPIC_EMPTY_WORD_MESSAGE,
  INVALID_TOPIC_MESSAGE,
  INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE,
  INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
} from "../../constants/shared.constants.js";

describe("validateTopic", () => {
  it("accepts a valid topic", () => {
    const validatedResp = validateTopic("topic.valid", false);
    expect(validatedResp.isValid).toBe(true);
  });

  it("accepts subscription wildcard *", () => {
    const validatedResp = validateTopic("orders.*", false);
    expect(validatedResp.isValid).toBe(true);
  });

  it("accepts subscription wildcard #", () => {
    const validatedResp = validateTopic("orders.#", false);
    expect(validatedResp.isValid).toBe(true);
  });

  it("rejects non-string topic", () => {
    const validatedResp = validateTopic(123, true);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_TOPIC_MESSAGE);
    }
  });

  it("rejects empty string topic", () => {
    const validatedResp = validateTopic("", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_TOPIC_MESSAGE);
    }
  });

  it("rejects whitespace-only topic", () => {
    const validatedResp = validateTopic("   ", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_TOPIC_MESSAGE);
    }
  });

  it("rejects topic with empty word", () => {
    const validatedResp = validateTopic("topic..empty", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_TOPIC_EMPTY_WORD_MESSAGE);
    }
  });

  it("rejects publish wildcard #", () => {
    const validatedResp = validateTopic("topic.#.wild", true);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(
        INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
      );
    }
  });

  it("rejects publish wildcard *", () => {
    const validatedResp = validateTopic("orders.*.updated", true);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(
        INVALID_TOPIC_WILDCARD_ON_PUBLISH_MESSAGE,
      );
    }
  });

  it("rejects misused wildcard on subscription", () => {
    const validatedResp = validateTopic("car*.edit", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(
        INVALID_TOPIC_MISUSED_WILDCARD_MESSAGE,
      );
    }
  });
});

describe("validateScope", () => {
  it("accepts local scope", () => {
    const validatedResp = validateScope("local");
    expect(validatedResp.isValid).toBe(true);
  });

  it("accepts distributed scope", () => {
    const validatedResp = validateScope("distributed");
    expect(validatedResp.isValid).toBe(true);
  });

  it("rejects non-string scope", () => {
    const validatedResp = validateScope(123);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });

  it("rejects empty string scope", () => {
    const validatedResp = validateScope("");
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });

  it("rejects whitespace-only scope", () => {
    const validatedResp = validateScope("   ");
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });

  it("rejects unknown scope value", () => {
    const validatedResp = validateScope("teste");
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_SCOPE_MESSAGE);
    }
  });
});

describe("validateEvent", () => {
  it("accepts a valid event", () => {
    const validatedResp = validateEvent("eventoValido", true);
    expect(validatedResp.isValid).toBe(true);
  });

  it("accepts subscription wildcard", () => {
    const validatedResp = validateEvent("*", false);
    expect(validatedResp.isValid).toBe(true);
  });

  it("rejects non-string event", () => {
    const validatedResp = validateEvent(123, false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_EVENT_MESSAGE);
    }
  });

  it("rejects empty string event", () => {
    const validatedResp = validateEvent("", true);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_EVENT_MESSAGE);
    }
  });

  it("rejects wildcard on published message", () => {
    const validatedResp = validateEvent("*", true);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(INVALID_EVENT_ASTERISK_MESSAGE);
    }
  });

  it("rejects multiple wildcards", () => {
    const validatedResp = validateEvent("*est*", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(
        INVALID_EVENT_MULTIPLE_ASTERISK_MESSAGE,
      );
    }
  });

  it("rejects misused wildcard", () => {
    const validatedResp = validateEvent("test*", false);
    expect(validatedResp.isValid).toBe(false);
    if (!validatedResp.isValid) {
      expect(validatedResp.errorMessage).toBe(
        INVALID_EVENT_MISSUSED_ASTERISK_MESSAGE,
      );
    }
  });
});
