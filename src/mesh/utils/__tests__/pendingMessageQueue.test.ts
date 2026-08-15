import { afterEach, describe, expect, it, jest } from "@jest/globals";
import { PendingMessageQueue } from "../pendingMessageQueue.js";
import type { QueueOverflowPolicy } from "../../typings/meshTypes.js";

describe("PendingMessageQueue", () => {
  afterEach(() => {
    (
      PendingMessageQueue as unknown as { HEAD_COMPACTION_THRESHOLD: number }
    ).HEAD_COMPACTION_THRESHOLD = 1024;
  });

  it("enqueues items while below maxSize", () => {
    const queue = new PendingMessageQueue<string>({
      maxSize: 3,
      overflowPolicy: "rejectIncoming",
    });

    expect(queue.enqueue("first")).toBe(true);
    expect(queue.enqueue("second")).toBe(true);
    expect(queue.size).toBe(2);
  });

  it("rejects enqueue and calls onDropped when maxSize is zero", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 0,
      overflowPolicy: "rejectIncoming",
      onDropped,
    });

    const accepted = queue.enqueue("rejected");

    expect(accepted).toBe(false);
    expect(onDropped).toHaveBeenCalledWith("rejected");
    expect(queue.size).toBe(0);
  });

  it("clamps negative maxSize to zero", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: -5,
      overflowPolicy: "rejectIncoming",
      onDropped,
    });

    expect(queue.enqueue("rejected")).toBe(false);
    expect(onDropped).toHaveBeenCalledWith("rejected");
  });

  it("returns undefined when dequeuing from an empty queue", () => {
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "rejectIncoming",
    });

    expect(queue.dequeue()).toBeUndefined();
  });

  it("clears all queued items", () => {
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "rejectIncoming",
    });

    queue.enqueue("first");
    queue.enqueue("second");
    queue.clear();

    expect(queue.size).toBe(0);
    expect(queue.dequeue()).toBeUndefined();
  });

  it("drops oldest item when overflow policy is dropOldest", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "dropOldest",
      onDropped,
    });

    queue.enqueue("first");
    queue.enqueue("second");

    const accepted = queue.enqueue("third");
    expect(accepted).toBe(true);
    expect(queue.dequeue()).toBe("second");
    expect(queue.dequeue()).toBe("third");
    expect(onDropped).toHaveBeenCalledWith("first");
  });

  it("does not call onDropped for dropOldest when dequeue returns undefined", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "dropOldest",
      onDropped,
    });

    queue.enqueue("first");
    queue.enqueue("second");
    jest.spyOn(queue, "dequeue").mockReturnValue(undefined);

    expect(queue.enqueue("third")).toBe(true);
    expect(onDropped).not.toHaveBeenCalled();
  });

  it("rejects incoming item when overflow policy is rejectIncoming", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 1,
      overflowPolicy: "rejectIncoming",
      onDropped,
    });

    queue.enqueue("first");
    const accepted = queue.enqueue("second");
    expect(accepted).toBe(false);
    expect(queue.dequeue()).toBe("first");
    expect(onDropped).toHaveBeenCalledWith("second");
  });

  it("drops newest item when overflow policy is replaceNewest", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "replaceNewest",
      onDropped,
    });

    queue.enqueue("first");
    queue.enqueue("second");
    const accepted = queue.enqueue("third");
    expect(accepted).toBe(true);
    expect(queue.dequeue()).toBe("first");
    expect(queue.dequeue()).toBe("third");
    expect(onDropped).toHaveBeenCalledWith("second");
  });

  it("does not call onDropped for replaceNewest when pop returns undefined", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 2,
      overflowPolicy: "replaceNewest",
      onDropped,
    });
    type QueueInternals = { buffer: string[] };

    queue.enqueue("first");
    queue.enqueue("second");
    jest
      .spyOn((queue as unknown as QueueInternals).buffer, "pop")
      .mockReturnValue(undefined);

    expect(queue.enqueue("third")).toBe(true);
    expect(onDropped).not.toHaveBeenCalled();
  });

  it("rejects incoming item for an unknown overflow policy via default branch", () => {
    const onDropped = jest.fn();
    const queue = new PendingMessageQueue<string>({
      maxSize: 1,
      overflowPolicy: "unknownPolicy" as QueueOverflowPolicy,
      onDropped,
    });

    queue.enqueue("first");
    const accepted = queue.enqueue("second");

    expect(accepted).toBe(false);
    expect(onDropped).toHaveBeenCalledWith("second");
  });

  it("compacts consumed prefix after enough items are dequeued", () => {
    (
      PendingMessageQueue as unknown as { HEAD_COMPACTION_THRESHOLD: number }
    ).HEAD_COMPACTION_THRESHOLD = 2;

    const queue = new PendingMessageQueue<string>({
      maxSize: 10,
      overflowPolicy: "rejectIncoming",
    });
    type QueueInternals = { buffer: string[]; headIndex: number };

    queue.enqueue("first");
    queue.enqueue("second");
    queue.enqueue("third");
    queue.enqueue("fourth");
    queue.enqueue("fifth");

    expect(queue.dequeue()).toBe("first");
    expect(queue.dequeue()).toBe("second");
    expect(queue.dequeue()).toBe("third");

    const internals = queue as unknown as QueueInternals;
    expect(internals.headIndex).toBe(0);
    expect(internals.buffer).toEqual(["fourth", "fifth"]);
    expect(queue.size).toBe(2);
  });
});
