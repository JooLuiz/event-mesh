import { describe, expect, it } from "@jest/globals";
import {
  isBoolean,
  isObject,
  isPositiveNumber,
  isValidString,
} from "../shared.validations.js";

describe("isObject", () => {
  it.each([
    [{}, true],
    [{ key: "value" }, true],
    [null, false],
    [[], false],
    [[1], false],
    ["str", false],
    [123, false],
    [undefined, false],
    [true, false],
  ])("isObject(%j) => %s", (input, expected) => {
    expect(isObject(input)).toBe(expected);
  });
});

describe("isValidString", () => {
  it.each([
    ["topic.valid", true],
    [" a ", true],
    ["", false],
    ["   ", false],
    [123, false],
    [null, false],
    [undefined, false],
  ])("isValidString(%j) => %s", (input, expected) => {
    expect(isValidString(input)).toBe(expected);
  });
});

describe("isPositiveNumber", () => {
  it.each([
    [1, true],
    [0.5, true],
    [999, true],
    [0, false],
    [-1, false],
    [NaN, false],
    [Infinity, false],
    ["1", false],
    [undefined, false],
  ])("isPositiveNumber(%j) => %s", (input, expected) => {
    expect(isPositiveNumber(input)).toBe(expected);
  });
});

describe("isBoolean", () => {
  it.each([
    [true, true],
    [false, true],
    ["true", false],
    [1, false],
    [null, false],
    [undefined, false],
  ])("isBoolean(%j) => %s", (input, expected) => {
    expect(isBoolean(input)).toBe(expected);
  });
});
