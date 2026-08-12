import { describe, expect, it } from "@jest/globals";
import { createDeliveryScheduler } from "../createDeliveryScheduler.js";
import { PerTopicDeliveryScheduler } from "../perTopicDeliveryScheduler.js";
import { SequentialDeliveryScheduler } from "../sequentialDeliveryScheduler.js";
import { SynchronousDeliveryScheduler } from "../synchronousDeliveryScheduler.js";
import type { DeliveryMode } from "../../../typings/meshTypes.js";

describe("createDeliveryScheduler", () => {
  it('returns SequentialDeliveryScheduler for "sequential" mode', () => {
    const scheduler = createDeliveryScheduler("sequential");

    expect(scheduler).toBeInstanceOf(SequentialDeliveryScheduler);
  });

  it("passes schedulerConfig to SequentialDeliveryScheduler", () => {
    const scheduler = createDeliveryScheduler("sequential", {
      maxIterationsPerTick: 1,
    });

    expect(scheduler).toBeInstanceOf(SequentialDeliveryScheduler);
  });

  it('returns PerTopicDeliveryScheduler for "perTopic" mode', () => {
    const scheduler = createDeliveryScheduler("perTopic");

    expect(scheduler).toBeInstanceOf(PerTopicDeliveryScheduler);
  });

  it("passes schedulerConfig to PerTopicDeliveryScheduler", () => {
    const scheduler = createDeliveryScheduler("perTopic", {
      localQueueMaxSize: 1,
    });

    expect(scheduler).toBeInstanceOf(PerTopicDeliveryScheduler);
  });

  it('returns SynchronousDeliveryScheduler for "synchronous" mode', () => {
    const scheduler = createDeliveryScheduler("synchronous");

    expect(scheduler).toBeInstanceOf(SynchronousDeliveryScheduler);
  });

  it("falls back to SynchronousDeliveryScheduler for unknown delivery mode", () => {
    const scheduler = createDeliveryScheduler("unknown" as DeliveryMode, {
      maxIterationsPerTick: 1,
    });

    expect(scheduler).toBeInstanceOf(SynchronousDeliveryScheduler);
  });
});
