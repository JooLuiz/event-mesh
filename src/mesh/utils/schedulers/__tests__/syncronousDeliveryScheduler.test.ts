import { describe, expect, it, jest } from "@jest/globals";
import { SynchronousDeliveryScheduler } from "../synchronousDeliveryScheduler.js";
import type { EventMeshMessage } from "../../../../typing/types.js";

describe("SyncronousDeliveryScheduler", () => {
  it("continues delivering to other subscribers when one callback throws", () => {
    const scheduler = new SynchronousDeliveryScheduler();

    const faillingCallback = jest.fn(() => {
      throw new Error("this callback failed");
    });
    const healthyCallback = jest.fn();

    const message: EventMeshMessage = {
      scope: "local",
      topic: "topic",
      event: "event",
      payload: {},
      broadcastToPeers: false,
      timestamp: Date.now(),
      origin: "mesh",
    };

    scheduler.scheduleDelivery(
      message,
      new Set([faillingCallback, healthyCallback]),
    );

    expect(faillingCallback).toHaveBeenCalledTimes(1);
    expect(healthyCallback).toHaveBeenCalledTimes(1);
  });
});
