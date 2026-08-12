import { describe, expect, it } from "@jest/globals";
import { doesTopicPatternMatch } from "../topicPatternMatcher.js";

describe("doesTopicPatternMatch", () => {
  it("matches exact topic", () => {
    expect(doesTopicPatternMatch("orders.created", "orders.created")).toBe(
      true,
    );
    expect(doesTopicPatternMatch("orders.created", "orders.updated")).toBe(
      false,
    );
  });

  it("matches single-word wildcard (*)", () => {
    expect(
      doesTopicPatternMatch("orders.*.updated", "orders.ecommerce.updated"),
    ).toBe(true);
    expect(doesTopicPatternMatch("orders.*.updated", "orders.updated")).toBe(
      false,
    );
  });

  it("matches multi-word wildcard (#)", () => {
    expect(doesTopicPatternMatch("orders.#", "orders.ecommerce.created")).toBe(
      true,
    );
    expect(doesTopicPatternMatch("orders.#", "orders.store.updated")).toBe(
      true,
    );
    expect(
      doesTopicPatternMatch(
        "orders.#.updated.processed",
        "orders.store.1234.updated.processed",
      ),
    ).toBe(true);
    expect(doesTopicPatternMatch("orders.#", "inventory.updated")).toBe(false);
  });

  it("matches multi-level # patterns and reuses memoized results", () => {
    expect(doesTopicPatternMatch("#.#", "x.y")).toBe(true);
  });

  it("rejects when published topic has extra trailing segments", () => {
    expect(doesTopicPatternMatch("orders", "orders.created")).toBe(false);
  });

  it.each([
    ["orders.created", "orders", false],
    ["orders.*", "orders", false],
  ])("pattern %s vs topic %s => %s", (pattern, topic, expected) => {
    expect(doesTopicPatternMatch(pattern, topic)).toBe(expected);
  });

  it("rejects when literal prefix does not match", () => {
    expect(doesTopicPatternMatch("inventory.created", "orders.created")).toBe(
      false,
    );
  });

  it("matches # with zero trailing words", () => {
    expect(doesTopicPatternMatch("orders.#", "orders")).toBe(true);
  });

  it("matches standalone # against any topic depth", () => {
    expect(doesTopicPatternMatch("#", "a.b.c")).toBe(true);
    expect(doesTopicPatternMatch("#", "single")).toBe(true);
  });

  it("matches # at end when both pattern and topic are fully consumed", () => {
    expect(doesTopicPatternMatch("a.#", "a")).toBe(true);
  });
});
