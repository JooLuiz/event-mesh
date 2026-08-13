import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import {
  createGatewayIncomingMessage,
  createMockGateway,
  createMockKafkaClient,
  createValidBrokerEnvelope,
} from "./adapter.test.helpers.js";

const mockKafkaClient = createMockKafkaClient();

const MockKafka = jest.fn(() => ({
  producer: () => mockKafkaClient.producer,
  consumer: () => mockKafkaClient.consumer,
}));

jest.unstable_mockModule("kafkajs", () => ({
  Kafka: MockKafka,
}));

const { KafkaGatewayAdapter } = await import("../KafkaGatewayAdapter.js");

describe("KafkaGatewayAdapter", () => {
  let eachMessageHandler:
    | ((payload: { message: { value?: Buffer } }) => Promise<void>)
    | undefined;

  beforeEach(() => {
    jest.clearAllMocks();
    eachMessageHandler = undefined;
    mockKafkaClient.consumer.run.mockImplementation(({ eachMessage }) => {
      eachMessageHandler = eachMessage;
      return Promise.resolve();
    });
  });

  afterEach(() => {
    jest.restoreAllMocks();
  });

  function createAdapter(
    overrides: Partial<ConstructorParameters<typeof KafkaGatewayAdapter>[0]> = {},
  ) {
    const mockGateway = createMockGateway();
    const onError = jest.fn();
    const adapter = new KafkaGatewayAdapter({
      bridgeSource: "kafka-bridge",
      kafkaConfig: { brokers: ["localhost:9092"] },
      consumerGroupId: "gateway-group",
      outboundTopic: "gateway-outbound",
      gatewayInstance:
        mockGateway as unknown as import("../../EventMeshGateway.js").EventMeshGateway,
      ownsGatewayLifecycle: false,
      onError,
      ...overrides,
    });

    return { adapter, mockGateway, onError };
  }

  it("connects producer and consumer and subscribes to outbound topic by default", async () => {
    const { adapter } = createAdapter();

    await adapter.start();

    expect(MockKafka).toHaveBeenCalledWith({ brokers: ["localhost:9092"] });
    expect(mockKafkaClient.producer.connect).toHaveBeenCalledTimes(1);
    expect(mockKafkaClient.consumer.connect).toHaveBeenCalledTimes(1);
    expect(mockKafkaClient.consumer.subscribe).toHaveBeenCalledWith({
      topic: "gateway-outbound",
      fromBeginning: false,
    });
  });

  it("subscribes to inboundTopic when provided", async () => {
    const { adapter } = createAdapter({
      inboundTopic: "gateway-inbound",
      fromBeginning: true,
    });

    await adapter.start();

    expect(mockKafkaClient.consumer.subscribe).toHaveBeenCalledWith({
      topic: "gateway-inbound",
      fromBeginning: true,
    });
  });

  it("publishes gateway messages using default topic partition key", async () => {
    const { adapter, mockGateway } = createAdapter();
    let gatewaySubscriber:
      | ((message: ReturnType<typeof createGatewayIncomingMessage>) => Promise<void>)
      | undefined;

    mockGateway.subscribe.mockImplementation((_topic, _event, callback) => {
      gatewaySubscriber = callback as typeof gatewaySubscriber;
      return jest.fn();
    });

    await adapter.start();
    await gatewaySubscriber?.(
      createGatewayIncomingMessage({ topic: "payments.completed" }),
    );

    expect(mockKafkaClient.producer.send).toHaveBeenCalledWith({
      topic: "gateway-outbound",
      messages: [
        expect.objectContaining({
          key: "payments.completed",
        }),
      ],
    });
  });

  it("publishes gateway messages using custom partition key factory", async () => {
    const { adapter, mockGateway } = createAdapter({
      partitionKeyFactory: (envelope) => `${envelope.topic}:${envelope.event}`,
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

    expect(mockKafkaClient.producer.send).toHaveBeenCalledWith({
      topic: "gateway-outbound",
      messages: [
        expect.objectContaining({
          key: "orders.created:orderCreated",
          headers: expect.objectContaining({
            bridgeSource: "kafka-bridge",
          }),
        }),
      ],
    });
  });

  it("skips kafka messages with empty values", async () => {
    const { adapter, mockGateway } = createAdapter();
    await adapter.start();

    await eachMessageHandler?.({ message: { value: undefined } });

    expect(mockGateway.publish).not.toHaveBeenCalled();
  });

  it("reports invalid broker envelopes from kafka", async () => {
    const { adapter, onError } = createAdapter();
    await adapter.start();

    await eachMessageHandler?.({
      message: { value: Buffer.from("{ invalid", "utf-8") },
    });

    expect(onError).toHaveBeenCalledWith(
      expect.objectContaining({ phase: "brokerToGateway" }),
    );
  });

  it("forwards valid kafka envelopes to the gateway", async () => {
    const { adapter, mockGateway } = createAdapter();
    await adapter.start();

    await eachMessageHandler?.({
      message: {
        value: Buffer.from(JSON.stringify(createValidBrokerEnvelope()), "utf-8"),
      },
    });

    expect(mockGateway.publish).toHaveBeenCalledTimes(1);
  });

  it("returns early when inbound handler is missing", async () => {
    const { adapter, mockGateway } = createAdapter();
    await adapter.start();

    (
      adapter as unknown as {
        inboundEnvelopeHandler: null;
      }
    ).inboundEnvelopeHandler = null;

    await eachMessageHandler?.({
      message: {
        value: Buffer.from(JSON.stringify(createValidBrokerEnvelope()), "utf-8"),
      },
    });

    expect(mockGateway.publish).not.toHaveBeenCalled();
  });

  it("reports consumer run failures", async () => {
    const runError = new Error("consumer run failed");
    let rejectConsumerRun: ((error: Error) => void) | undefined;

    mockKafkaClient.consumer.run.mockReturnValue(
      new Promise((_resolve, reject) => {
        rejectConsumerRun = reject;
      }),
    );

    const { adapter, onError } = createAdapter();
    await adapter.start();
    rejectConsumerRun?.(runError);

    await new Promise((resolve) => setTimeout(resolve, 0));

    expect(onError).toHaveBeenCalledWith({
      phase: "brokerToGateway",
      error: runError,
    });
  });

  it("disconnects broker clients when connected", async () => {
    const { adapter } = createAdapter();
    await adapter.start();
    await adapter.stop();

    expect(mockKafkaClient.consumer.disconnect).toHaveBeenCalledTimes(1);
    expect(mockKafkaClient.producer.disconnect).toHaveBeenCalledTimes(1);
  });

  it("returns early on disconnect when broker was never connected", async () => {
    const { adapter } = createAdapter();
    await adapter.start();
    await adapter.stop();

    mockKafkaClient.consumer.disconnect.mockClear();
    mockKafkaClient.producer.disconnect.mockClear();

    await (
      adapter as unknown as { disconnectBroker: () => Promise<void> }
    ).disconnectBroker();

    expect(mockKafkaClient.consumer.disconnect).not.toHaveBeenCalled();
    expect(mockKafkaClient.producer.disconnect).not.toHaveBeenCalled();
  });

  it("publishes kafka headers with empty strings when client ids are null", async () => {
    const { adapter } = createAdapter();
    await adapter.start();

    await (
      adapter as unknown as {
        publishEnvelopeToBroker: (
          envelope: ReturnType<typeof createValidBrokerEnvelope>,
        ) => Promise<void>;
      }
    ).publishEnvelopeToBroker({
      ...createValidBrokerEnvelope(),
      sourceClientId: null as unknown as string,
      targetClientId: null as unknown as string,
    });

    expect(mockKafkaClient.producer.send).toHaveBeenCalledWith({
      topic: "gateway-outbound",
      messages: [
        expect.objectContaining({
          headers: expect.objectContaining({
            sourceClientId: "",
            targetClientId: "",
          }),
        }),
      ],
    });
  });
});
