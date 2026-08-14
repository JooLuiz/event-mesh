import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { BRIDGED_SOURCE_MUST_NOT_BE_EMPTY } from "../../constants/gateway.constants.js";
import type { BrokerMessageEnvelope } from "../../typings/gatewayTypes.js";
import {
  TestGatewayBrokerAdapter,
  createGatewayIncomingMessage,
  createMockGateway,
  createValidBrokerEnvelope,
} from "./adapter.test.helpers.js";

describe("BaseGatewayBrokerAdapter", () => {
  let consoleErrorSpy: ReturnType<typeof jest.spyOn>;

  beforeEach(() => {
    consoleErrorSpy = jest.spyOn(console, "error").mockImplementation(() => {});
  });

  afterEach(() => {
    consoleErrorSpy.mockRestore();
  });

  it("throws when bridgeSource is empty", () => {
    expect(
      () =>
        new TestGatewayBrokerAdapter({
          bridgeSource: "   ",
          onError: jest.fn(),
        }),
    ).toThrow(BRIDGED_SOURCE_MUST_NOT_BE_EMPTY);
  });

  it("reports errors through onError when provided", () => {
    const onError = jest.fn();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      onError,
    });

    adapter.testNotifyError("start", new Error("start failed"));

    expect(onError).toHaveBeenCalledWith({
      phase: "start",
      error: expect.any(Error),
    });
  });

  it("logs errors when onError is not provided", () => {
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      onError: jest.fn(),
    });

    Object.defineProperty(adapter, "onError", { value: undefined });
    adapter.testNotifyError("stop", new Error("stop failed"));

    expect(consoleErrorSpy).toHaveBeenCalled();
  });

  it("does not forward envelopes that originated from the same bridge source", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError: jest.fn(),
    });

    await adapter.testForwardEnvelopeToGateway(
      createValidBrokerEnvelope({ bridgeSource: "bridge-a" }),
    );

    expect(mockGateway.publish).not.toHaveBeenCalled();
  });

  it("forwards broker envelopes to the gateway", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError: jest.fn(),
    });
    const envelope = createValidBrokerEnvelope({
      bridgeSource: "bridge-b",
      targetClientId: "client-9",
      traceId: "trace-from-broker",
    });

    await adapter.testForwardEnvelopeToGateway(envelope);

    expect(mockGateway.publish).toHaveBeenCalledWith({
      topic: envelope.topic,
      event: envelope.event,
      payload: envelope.payload,
      targetClientId: "client-9",
      traceId: "trace-from-broker",
    });
  });

  it("starts gateway, subscribes, and starts broker consumer when owning lifecycle", async () => {
    const mockGateway = createMockGateway();
    let subscribedCallback:
      | ((message: ReturnType<typeof createGatewayIncomingMessage>) => Promise<void>)
      | undefined;

    mockGateway.subscribe.mockImplementation((_topic, _event, callback) => {
      subscribedCallback = callback as typeof subscribedCallback;
      return jest.fn();
    });

    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError: jest.fn(),
    });

    await adapter.start();

    expect(mockGateway.start).toHaveBeenCalledTimes(1);
    expect(mockGateway.subscribe).toHaveBeenCalledWith("#", "*", expect.any(Function));
    expect(adapter.hooks.connectBroker).toHaveBeenCalledTimes(1);
    expect(adapter.hooks.startBrokerConsumer).toHaveBeenCalledTimes(1);

    await subscribedCallback?.(createGatewayIncomingMessage());
    expect(adapter.hooks.publishEnvelopeToBroker).toHaveBeenCalledTimes(1);
  });

  it("skips gateway lifecycle when ownsGatewayLifecycle is false", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: false,
      onError: jest.fn(),
    });

    await adapter.start();
    await adapter.stop();

    expect(mockGateway.start).not.toHaveBeenCalled();
    expect(mockGateway.stop).not.toHaveBeenCalled();
  });

  it("is idempotent on repeated start calls", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError: jest.fn(),
    });

    await adapter.start();
    await adapter.start();

    expect(adapter.hooks.connectBroker).toHaveBeenCalledTimes(1);
  });

  it("cleans up when start fails after gateway startup", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError,
    });

    adapter.hooks.connectBroker.mockRejectedValueOnce(new Error("broker down"));

    await expect(adapter.start()).rejects.toThrow("broker down");

    expect(onError).toHaveBeenCalledWith({
      phase: "start",
      error: expect.any(Error),
    });
    expect(mockGateway.stop).toHaveBeenCalledTimes(1);
    expect(adapter.hooks.disconnectBroker).toHaveBeenCalledTimes(1);
  });

  it("forwards inbound broker envelopes through the gateway", async () => {
    const mockGateway = createMockGateway();
    let inboundHandler: ((envelope: BrokerMessageEnvelope) => Promise<void>) | undefined;
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError: jest.fn(),
    });

    adapter.hooks.startBrokerConsumer.mockImplementation(async (handler) => {
      inboundHandler = handler;
    });

    await adapter.start();
    await inboundHandler?.(
      createValidBrokerEnvelope({ bridgeSource: "bridge-b" }),
    );

    expect(mockGateway.publish).toHaveBeenCalledTimes(1);
  });

  it("returns early on stop when adapter was never started", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError: jest.fn(),
    });

    await adapter.stop();

    expect(mockGateway.stop).not.toHaveBeenCalled();
    expect(adapter.hooks.disconnectBroker).not.toHaveBeenCalled();
  });

  it("rethrows the first stop error after notifying", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError,
    });
    const disconnectError = new Error("disconnect failed");

    await adapter.start();
    adapter.hooks.disconnectBroker.mockRejectedValueOnce(disconnectError);

    await expect(adapter.stop()).rejects.toThrow("disconnect failed");
    expect(onError).toHaveBeenCalledWith({
      phase: "stop",
      error: disconnectError,
    });
  });

  it("reports gateway stop errors during adapter stop", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError,
    });
    const stopError = new Error("gateway stop failed");

    await adapter.start();
    mockGateway.stop.mockRejectedValueOnce(stopError);

    await expect(adapter.stop()).rejects.toThrow("gateway stop failed");
    expect(onError).toHaveBeenCalledWith({
      phase: "stop",
      error: stopError,
    });
  });

  it("notifies and rethrows when inbound broker forwarding fails", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    let inboundHandler: ((envelope: BrokerMessageEnvelope) => Promise<void>) | undefined;
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError,
    });
    const forwardError = new Error("forward failed");

    mockGateway.publish.mockImplementation(() => {
      throw forwardError;
    });
    adapter.hooks.startBrokerConsumer.mockImplementation(async (handler) => {
      inboundHandler = handler;
    });

    await adapter.start();

    await expect(
      inboundHandler?.(createValidBrokerEnvelope({ bridgeSource: "bridge-b" })),
    ).rejects.toThrow("forward failed");

    expect(onError).toHaveBeenCalledWith({
      phase: "brokerToGateway",
      error: forwardError,
    });
  });

  it("notifies gatewayToBroker errors without rethrowing from subscriber callback", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    let subscribedCallback:
      | ((message: ReturnType<typeof createGatewayIncomingMessage>) => Promise<void>)
      | undefined;

    mockGateway.subscribe.mockImplementation((_topic, _event, callback) => {
      subscribedCallback = callback as typeof subscribedCallback;
      return jest.fn();
    });

    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      onError,
    });
    const publishError = new Error("publish failed");

    adapter.hooks.publishEnvelopeToBroker.mockRejectedValueOnce(publishError);
    await adapter.start();
    await subscribedCallback?.(createGatewayIncomingMessage());

    expect(onError).toHaveBeenCalledWith({
      phase: "gatewayToBroker",
      error: publishError,
    });
  });

  it("does not stop gateway during failed start when lifecycle is not owned", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: false,
      onError: jest.fn(),
    });

    adapter.hooks.connectBroker.mockRejectedValueOnce(new Error("connect failed"));

    await expect(adapter.start()).rejects.toThrow("connect failed");
    expect(mockGateway.stop).not.toHaveBeenCalled();
  });

  it("cleans up subscription when consumer startup fails", async () => {
    const mockGateway = createMockGateway();
    const unsubscribe = jest.fn();
    mockGateway.subscribe.mockReturnValue(unsubscribe);
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError: jest.fn(),
    });

    adapter.hooks.startBrokerConsumer.mockRejectedValueOnce(
      new Error("consumer failed"),
    );

    await expect(adapter.start()).rejects.toThrow("consumer failed");
    expect(unsubscribe).toHaveBeenCalledTimes(1);
  });

  it("reports errors from safe disconnect and safe stop during failed start cleanup", async () => {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: true,
      onError,
    });

    adapter.hooks.connectBroker.mockRejectedValueOnce(new Error("connect failed"));
    adapter.hooks.disconnectBroker.mockRejectedValueOnce(new Error("disconnect failed"));
    mockGateway.stop.mockRejectedValueOnce(new Error("gateway stop failed"));

    await expect(adapter.start()).rejects.toThrow("connect failed");

    expect(onError).toHaveBeenCalledWith({
      phase: "stop",
      error: expect.any(Error),
    });
  });

  it("stops cleanly when gateway unsubscribe handler is missing", async () => {
    const mockGateway = createMockGateway();
    const adapter = new TestGatewayBrokerAdapter({
      bridgeSource: "bridge-a",
      gatewayInstance: mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: false,
      onError: jest.fn(),
    });

    await adapter.start();
    (
      adapter as unknown as { unsubscribeFromGateway: (() => void) | undefined }
    ).unsubscribeFromGateway = undefined;

    await expect(adapter.stop()).resolves.toBeUndefined();
    expect(adapter.hooks.disconnectBroker).toHaveBeenCalledTimes(1);
  });
});
