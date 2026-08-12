import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import type { ConsumeMessage } from "amqplib";
import { MULTI_WORD_WILDCARD } from "../../../constants/shared.constants.js";
import {
  DEFAULT_DLQ_NAME,
  DEFAULT_DLX_NAME,
  RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY,
  RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY,
  RABBITMQ_CONNECTION_LOST,
  RABBITMQ_CONNECTION_RECOVERED,
} from "../../constants/gateway.constants.js";
import type { BrokerMessageEnvelope } from "../../typings/gatewayTypes.js";
import {
  createGatewayIncomingMessage,
  createMockAmqpChannel,
  createMockAmqpConnection,
  createMockGateway,
  createValidBrokerEnvelope,
} from "./adapter.test.helpers.js";
import {
  createConsumeMessage,
  flushPromises,
  getAdapterInternals,
  getRegisteredHandler,
} from "./RabbitMqGatewayAdapter.test.helpers.js";

const mockConnect = jest.fn();
let mockChannel = createMockAmqpChannel();
let mockConnection = createMockAmqpConnection(mockChannel);
let consumeCallback: ((message: ConsumeMessage | null) => void) | undefined;

jest.unstable_mockModule("amqplib", () => ({
  default: {
    connect: mockConnect,
  },
}));

const { RabbitMqGatewayAdapter } = await import("../RabbitMqGatewayAdapter.js");

describe("RabbitMqGatewayAdapter", () => {
  beforeEach(() => {
    jest.clearAllMocks();
    consumeCallback = undefined;
    mockChannel = createMockAmqpChannel();
    mockConnection = createMockAmqpConnection(mockChannel);
    mockConnect.mockReset();
    mockConnect.mockResolvedValue(mockConnection);
    mockChannel.consume.mockImplementation(
      async (_queue, callback: (message: ConsumeMessage | null) => void) => {
        consumeCallback = callback;
        return { consumerTag: "consumer-tag-1" };
      },
    );
  });

  afterEach(async () => {
    jest.useRealTimers();
  });

  function createAdapter(
    overrides: Partial<ConstructorParameters<typeof RabbitMqGatewayAdapter>[0]> = {},
  ) {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new RabbitMqGatewayAdapter({
      bridgeSource: "rabbit-bridge",
      connectionUrl: "amqp://localhost",
      exchangeName: "event-gateway",
      inboundQueueName: "event-gateway-inbound",
      gatewayInstance:
        mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: false,
      onError,
      ...overrides,
    });

    return { adapter, mockGateway, onError };
  }

  it("connects, asserts topology, and binds the inbound queue", async () => {
    const { adapter } = createAdapter();

    await adapter.start();

    expect(mockConnect).toHaveBeenCalledWith("amqp://localhost");
    expect(mockChannel.assertExchange).toHaveBeenCalledWith(
      "event-gateway",
      "topic",
      { durable: true },
    );
    expect(mockChannel.assertQueue).toHaveBeenCalledWith(
      "event-gateway-inbound",
      expect.objectContaining({ durable: true }),
    );
    expect(mockChannel.bindQueue).toHaveBeenCalledWith(
      "event-gateway-inbound",
      "event-gateway",
      MULTI_WORD_WILDCARD,
    );
    expect(mockChannel.prefetch).toHaveBeenCalledWith(100);
  });

  it("asserts dead-letter exchange and queue when DLX is enabled", async () => {
    const { adapter } = createAdapter({ sendDeadMessagesToDLX: true });

    await adapter.start();

    expect(mockChannel.assertExchange).toHaveBeenCalledWith(
      DEFAULT_DLX_NAME,
      "direct",
      { durable: true },
    );
    expect(mockChannel.assertQueue).toHaveBeenCalledWith(
      DEFAULT_DLQ_NAME,
      { durable: true },
    );
  });

  it("publishes gateway messages to the broker", async () => {
    const { adapter, mockGateway } = createAdapter({
      outboundRoutingKeyFactory: (envelope) =>
        `${envelope.topic}.${envelope.event}`,
    });
    let gatewaySubscriber:
      | ((message: ReturnType<typeof createGatewayIncomingMessage>) => Promise<void>)
      | undefined;

    mockGateway.subscribe.mockImplementation((_topic, _event, callback) => {
      gatewaySubscriber = callback as typeof gatewaySubscriber;
      return jest.fn();
    });

    await adapter.start();
    await gatewaySubscriber?.(createGatewayIncomingMessage());

    expect(mockChannel.publish).toHaveBeenCalledWith(
      "event-gateway",
      "orders.created.orderCreated",
      expect.any(Buffer),
      expect.objectContaining({
        contentType: "application/json",
        persistent: true,
      }),
    );
  });

  it("acks invalid broker envelopes and reports an error", async () => {
    const { adapter, onError } = createAdapter();

    await adapter.start();
    consumeCallback?.(createConsumeMessage("{ invalid"));

    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(mockChannel.ack).toHaveBeenCalledTimes(1);
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ phase: "brokerToGateway" }),
    );
  });

  it("nacks messages when inbound handler is missing", async () => {
    const { adapter } = createAdapter({ requeueOnConsumerError: true });

    await adapter.start();
    getAdapterInternals(adapter).inboundEnvelopeHandler = null;
    consumeCallback?.(createConsumeMessage(JSON.stringify(createValidBrokerEnvelope())));

    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(mockChannel.nack).toHaveBeenCalledWith(
      expect.anything(),
      false,
      true,
    );
  });

  it("acks successfully processed messages", async () => {
    const { adapter, mockGateway } = createAdapter();
    await adapter.start();

    consumeCallback?.(
      createConsumeMessage(JSON.stringify(createValidBrokerEnvelope())),
    );
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(mockChannel.ack).toHaveBeenCalledTimes(1);
    expect(mockGateway.publish).toHaveBeenCalledTimes(1);
  });

  it("nacks messages when inbound handler throws", async () => {
    const { adapter, onError, mockGateway } = createAdapter({
      requeueOnConsumerError: false,
    });

    mockGateway.publish.mockImplementation(() => {
      throw new Error("forward failed");
    });

    await adapter.start();
    consumeCallback?.(
      createConsumeMessage(
        JSON.stringify(createValidBrokerEnvelope({ bridgeSource: "other-bridge" })),
      ),
    );
    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(mockChannel.nack).toHaveBeenCalledWith(
      expect.anything(),
      false,
      false,
    );
    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ phase: "brokerToGateway" }),
    );
  });

  it("ignores null consume callbacks", async () => {
    const { adapter } = createAdapter();
    await adapter.start();

    expect(() => consumeCallback?.(null)).not.toThrow();
  });

  it("disconnects broker resources and clears reconnect timers", async () => {
    jest.useFakeTimers();
    const { adapter } = createAdapter();
    await adapter.start();

    const connectionCloseHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "close",
    )?.[1] as (() => void) | undefined;
    connectionCloseHandler?.();

    jest.advanceTimersByTime(5000);
    await Promise.resolve();

    await adapter.stop();

    expect(mockChannel.cancel).toHaveBeenCalledWith("consumer-tag-1");
    expect(mockChannel.close).toHaveBeenCalled();
    expect(mockConnection.close).toHaveBeenCalled();
  });

  it("handles broker disconnect and reconnects successfully", async () => {
    jest.useFakeTimers();
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    connectionErrorHandler?.(new Error("connection dropped"));
    await flushPromises();

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: expect.objectContaining({
          message: RABBITMQ_CONNECTION_LOST(5000),
        }),
      }),
    );

    await jest.advanceTimersByTimeAsync(5000);
    await flushPromises();

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: expect.objectContaining({
          message: RABBITMQ_CONNECTION_RECOVERED,
        }),
      }),
    );
  });

  it("retries reconnect when recovery fails", async () => {
    jest.useFakeTimers();
    const { adapter } = createAdapter();
    await adapter.start();

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    mockConnect.mockRejectedValueOnce(new Error("still down"));
    connectionErrorHandler?.(new Error("connection dropped"));
    await flushPromises();
    await jest.advanceTimersByTimeAsync(5000);
    await flushPromises();

    expect(mockConnect.mock.calls.length).toBeGreaterThan(1);
  });

  it("handles connection close event", async () => {
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const connectionCloseHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "close",
    )?.[1] as (() => void) | undefined;

    onError.mockClear();
    connectionCloseHandler?.();

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: expect.objectContaining({
          message: RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY,
        }),
      }),
    );
  });

  it("handles channel error event", async () => {
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const channelErrorHandler = mockChannel.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    channelErrorHandler?.(new Error("channel error"));

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: expect.any(Error),
      }),
    );
  });

  it("handles channel close event", async () => {
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const channelCloseHandler = mockChannel.on.mock.calls.find(
      ([event]) => event === "close",
    )?.[1] as (() => void) | undefined;

    channelCloseHandler?.();

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY,
      }),
    );
  });

  it("ignores connection events while disconnecting", async () => {
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    mockConnection.close.mockImplementation(async () => {
      connectionErrorHandler?.(new Error("ignored error"));
    });

    await adapter.stop();

    expect(onError).not.toHaveBeenCalledWith(
      expect.objectContaining({
        error: expect.objectContaining({ message: "ignored error" }),
      }),
    );
  });

  it("clears pending reconnect timer when disconnecting", async () => {
    jest.useFakeTimers();
    const { adapter } = createAdapter();
    await adapter.start();

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    connectionErrorHandler?.(new Error("connection dropped"));
    await flushPromises();
    expect(getAdapterInternals(adapter).reconnectTimeout).not.toBeNull();

    await adapter.stop();

    expect(getAdapterInternals(adapter).reconnectTimeout).toBeNull();
  });

  it("publishes with topic routing key when factory is not provided", async () => {
    const { adapter, mockGateway } = createAdapter();
    let gatewaySubscriber:
      | ((message: ReturnType<typeof createGatewayIncomingMessage>) => Promise<void>)
      | undefined;

    mockGateway.subscribe.mockImplementation((_topic, _event, callback) => {
      gatewaySubscriber = callback as typeof gatewaySubscriber;
      return jest.fn();
    });

    await adapter.start();
    await gatewaySubscriber?.(createGatewayIncomingMessage({ topic: "payments.completed" }));

    expect(mockChannel.publish).toHaveBeenCalledWith(
      "event-gateway",
      "payments.completed",
      expect.any(Buffer),
      expect.any(Object),
    );
  });

  it("does not start duplicate reconnect handling while reconnect is in progress", async () => {
    jest.useFakeTimers();
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    connectionErrorHandler?.(new Error("connection dropped"));
    await flushPromises();
    connectionErrorHandler?.(new Error("connection dropped again"));
    await flushPromises();

    const connectionLostCalls = onError.mock.calls.filter(
      ([context]) =>
        context.error instanceof Error &&
        context.error.message === RABBITMQ_CONNECTION_LOST(5000),
    );

    expect(connectionLostCalls).toHaveLength(1);
  });

  it("skips consumer cancellation when consumer tag is missing", async () => {
    const { adapter } = createAdapter();
    await adapter.start();

    (
      adapter as unknown as { consumerTag: string | null }
    ).consumerTag = null;

    await adapter.stop();

    expect(mockChannel.cancel).not.toHaveBeenCalled();
  });

  it("throws when channel is required before initialization", () => {
    const { adapter } = createAdapter();

    expect(() =>
      (
        adapter as unknown as { getRequiredChannel: () => unknown }
      ).getRequiredChannel(),
    ).toThrow("RabbitMQ channel is not initialized.");
  });

  it("handles connection close event and schedules reconnect", async () => {
    jest.useFakeTimers();
    const { adapter, onError } = createAdapter();
    await adapter.start();

    const connectionCloseHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "close",
    )?.[1] as (() => void) | undefined;

    connectionCloseHandler?.();
    await flushPromises();

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({
        phase: "brokerToGateway",
        error: expect.objectContaining({
          message: RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY,
        }),
      }),
    );
  });

  it("restarts broker consumer after successful reconnect when handler was registered", async () => {
    jest.useFakeTimers();
    const { adapter } = createAdapter();
    await adapter.start();
    const initialConsumeCalls = mockChannel.consume.mock.calls.length;

    const connectionErrorHandler = mockConnection.on.mock.calls.find(
      ([event]) => event === "error",
    )?.[1] as ((error: Error) => void) | undefined;

    connectionErrorHandler?.(new Error("connection dropped"));
    await flushPromises();
    await jest.advanceTimersByTimeAsync(5000);
    await flushPromises();

    expect(mockChannel.consume.mock.calls.length).toBeGreaterThan(
      initialConsumeCalls,
    );
  });

  it("publishes envelope headers with empty strings when client ids are null", async () => {
    const { adapter } = createAdapter();
    await adapter.start();

    await (
      adapter as unknown as {
        publishEnvelopeToBroker: (envelope: BrokerMessageEnvelope) => Promise<void>;
      }
    ).publishEnvelopeToBroker({
      ...createValidBrokerEnvelope(),
      sourceClientId: null as unknown as string,
      targetClientId: null as unknown as string,
    });

    expect(mockChannel.publish).toHaveBeenCalledWith(
      "event-gateway",
      "orders.created",
      expect.any(Buffer),
      expect.objectContaining({
        headers: expect.objectContaining({
          sourceClientId: "",
          targetClientId: "",
        }),
      }),
    );
  });

  it("disconnectBroker succeeds when connection is already null", async () => {
    const { adapter } = createAdapter();
    await adapter.start();

    (
      adapter as unknown as { connection: typeof mockConnection | null }
    ).connection = null;

    await expect(adapter.stop()).resolves.toBeUndefined();
    expect(mockConnection.close).not.toHaveBeenCalled();
  });

  describe("broker disconnect edge cases", () => {
    it("swallows channel close rejection during broker disconnect", async () => {
      jest.useFakeTimers();
      const { adapter, onError } = createAdapter();
      await adapter.start();

      mockChannel.close.mockRejectedValueOnce(new Error("channel close failed"));
      getRegisteredHandler(mockConnection, "error")?.(
        new Error("connection dropped"),
      );
      await flushPromises();

      expect(onError).toHaveBeenCalledWith(
        expect.objectContaining({
          phase: "brokerToGateway",
          error: expect.objectContaining({
            message: RABBITMQ_CONNECTION_LOST(5000),
          }),
        }),
      );
    });

    it("swallows connection close rejection during broker disconnect", async () => {
      jest.useFakeTimers();
      const { adapter, onError } = createAdapter();
      await adapter.start();

      mockConnection.close.mockRejectedValueOnce(
        new Error("connection close failed"),
      );
      getRegisteredHandler(mockConnection, "error")?.(
        new Error("connection dropped"),
      );
      await flushPromises();

      expect(onError).toHaveBeenCalledWith(
        expect.objectContaining({
          phase: "brokerToGateway",
          error: expect.objectContaining({
            message: RABBITMQ_CONNECTION_LOST(5000),
          }),
        }),
      );
    });

    it("skips connection cleanup when connection is already null", async () => {
      jest.useFakeTimers();
      const { adapter } = createAdapter();
      await adapter.start();

      getAdapterInternals(adapter).connection = null;
      mockConnection.close.mockClear();

      getRegisteredHandler(mockConnection, "error")?.(
        new Error("connection dropped"),
      );
      await flushPromises();

      expect(mockConnection.close).not.toHaveBeenCalled();
    });

    it("skips consumer restart on reconnect when inbound handler was cleared", async () => {
      jest.useFakeTimers();
      const { adapter } = createAdapter();
      await adapter.start();
      const consumeCallsAfterStart = mockChannel.consume.mock.calls.length;

      getRegisteredHandler(mockConnection, "error")?.(
        new Error("connection dropped"),
      );
      await flushPromises();
      getAdapterInternals(adapter).inboundEnvelopeHandler = null;
      await jest.advanceTimersByTimeAsync(5000);
      await flushPromises();

      expect(mockChannel.consume.mock.calls.length).toBe(consumeCallsAfterStart);
    });
  });

  describe("disconnect guards", () => {
    it("ignores connection close while disconnecting", async () => {
      const { adapter, onError } = createAdapter();
      await adapter.start();

      const connectionCloseHandler = getRegisteredHandler(mockConnection, "close");
      mockConnection.close.mockImplementation(async () => {
        connectionCloseHandler?.();
      });

      await adapter.stop();

      expect(onError).not.toHaveBeenCalledWith(
        expect.objectContaining({
          error: expect.objectContaining({
            message: RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY,
          }),
        }),
      );
    });

    it("ignores channel error while disconnecting", async () => {
      const { adapter, onError } = createAdapter();
      await adapter.start();

      const channelErrorHandler = getRegisteredHandler(mockChannel, "error");
      mockChannel.close.mockImplementation(async () => {
        channelErrorHandler?.(new Error("ignored channel error"));
      });

      await adapter.stop();

      expect(onError).not.toHaveBeenCalledWith(
        expect.objectContaining({
          error: expect.objectContaining({ message: "ignored channel error" }),
        }),
      );
    });

    it("ignores channel close while disconnecting", async () => {
      const { adapter, onError } = createAdapter();
      await adapter.start();

      const channelCloseHandler = getRegisteredHandler(mockChannel, "close");
      mockChannel.close.mockImplementation(async () => {
        channelCloseHandler?.();
      });

      await adapter.stop();

      expect(onError).not.toHaveBeenCalledWith(
        expect.objectContaining({
          error: RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY,
        }),
      );
    });
  });
});
