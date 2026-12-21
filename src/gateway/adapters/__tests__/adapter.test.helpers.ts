import { jest } from "@jest/globals";
import { BaseGatewayBrokerAdapter } from "../BaseGatewayBrokerAdapter.js";
import type { EventMeshGateway } from "../../EventMeshGateway.js";
import type {
  AdapterErrorContext,
  BaseGatewayBrokerAdapterOptions,
  BrokerMessageEnvelope,
  GatewayIncomingMessageWithClientId,
} from "../../typings/gatewayTypes.js";

function createValidBrokerEnvelope(
  overrides: Partial<BrokerMessageEnvelope> = {},
): BrokerMessageEnvelope {
  return {
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    timestamp: Date.now(),
    broadcastToPeers: false,
    origin: "mesh",
    bridgeSource: "broker-a",
    ...overrides,
  };
}

function createGatewayIncomingMessage(
  overrides: Partial<GatewayIncomingMessageWithClientId> = {},
): GatewayIncomingMessageWithClientId {
  return {
    sourceClientId: "client-1",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

interface MockGateway {
  start: ReturnType<typeof jest.fn>;
  stop: ReturnType<typeof jest.fn>;
  publish: ReturnType<typeof jest.fn>;
  subscribe: ReturnType<typeof jest.fn>;
}

function createMockGateway(): MockGateway {
  const unsubscribe = jest.fn();
  return {
    start: jest.fn(async () => undefined),
    stop: jest.fn(async () => undefined),
    publish: jest.fn(),
    subscribe: jest.fn(() => unsubscribe),
  };
}

interface TestAdapterHooks {
  connectBroker: ReturnType<typeof jest.fn>;
  disconnectBroker: ReturnType<typeof jest.fn>;
  startBrokerConsumer: ReturnType<typeof jest.fn>;
  publishEnvelopeToBroker: ReturnType<typeof jest.fn>;
}

class TestGatewayBrokerAdapter extends BaseGatewayBrokerAdapter {
  readonly hooks: TestAdapterHooks;
  readonly testNotifyError: (
    phase: AdapterErrorContext["phase"],
    error: unknown,
  ) => void;
  readonly testForwardEnvelopeToGateway: (
    envelope: BrokerMessageEnvelope,
  ) => Promise<void>;

  constructor(options: BaseGatewayBrokerAdapterOptions) {
    super(options);
    this.hooks = {
      connectBroker: jest.fn(async () => undefined),
      disconnectBroker: jest.fn(async () => undefined),
      startBrokerConsumer: jest.fn(async () => undefined),
      publishEnvelopeToBroker: jest.fn(async () => undefined),
    };
    this.testNotifyError = this.notifyError.bind(this);
    this.testForwardEnvelopeToGateway =
      this.forwardEnvelopeToGateway.bind(this);
  }

  protected connectBroker = async (): Promise<void> => {
    await this.hooks.connectBroker();
  };

  protected disconnectBroker = async (): Promise<void> => {
    await this.hooks.disconnectBroker();
  };

  protected startBrokerConsumer = async (
    onEnvelope: (envelope: BrokerMessageEnvelope) => Promise<void>,
  ): Promise<void> => {
    await this.hooks.startBrokerConsumer(onEnvelope);
  };

  protected publishEnvelopeToBroker = async (
    envelope: BrokerMessageEnvelope,
  ): Promise<void> => {
    await this.hooks.publishEnvelopeToBroker(envelope);
  };
}

interface MockAmqpChannel {
  assertExchange: ReturnType<typeof jest.fn>;
  assertQueue: ReturnType<typeof jest.fn>;
  bindQueue: ReturnType<typeof jest.fn>;
  prefetch: ReturnType<typeof jest.fn>;
  consume: ReturnType<typeof jest.fn>;
  publish: ReturnType<typeof jest.fn>;
  ack: ReturnType<typeof jest.fn>;
  nack: ReturnType<typeof jest.fn>;
  cancel: ReturnType<typeof jest.fn>;
  close: ReturnType<typeof jest.fn>;
  on: ReturnType<typeof jest.fn>;
}

interface MockAmqpConnection {
  createChannel: ReturnType<typeof jest.fn>;
  close: ReturnType<typeof jest.fn>;
  on: ReturnType<typeof jest.fn>;
}

function createMockAmqpChannel(): MockAmqpChannel {
  const channelHandlers = new Map<string, (...args: unknown[]) => void>();
  const channel: MockAmqpChannel = {
    assertExchange: jest.fn(async () => undefined),
    assertQueue: jest.fn(async () => undefined),
    bindQueue: jest.fn(async () => undefined),
    prefetch: jest.fn(async () => undefined),
    consume: jest.fn(async () => ({ consumerTag: "consumer-tag-1" })),
    publish: jest.fn(() => true),
    ack: jest.fn(),
    nack: jest.fn(),
    cancel: jest.fn(async () => undefined),
    close: jest.fn(async () => undefined),
    on: jest.fn((event: string, handler: (...args: unknown[]) => void) => {
      channelHandlers.set(event, handler);
    }),
  };
  return channel;
}

function createMockAmqpConnection(
  channel: MockAmqpChannel,
): MockAmqpConnection {
  const connectionHandlers = new Map<string, (...args: unknown[]) => void>();
  return {
    createChannel: jest.fn(async () => channel),
    close: jest.fn(async () => undefined),
    on: jest.fn((event: string, handler: (...args: unknown[]) => void) => {
      connectionHandlers.set(event, handler);
    }),
  };
}

interface MockKafkaProducer {
  connect: ReturnType<typeof jest.fn>;
  disconnect: ReturnType<typeof jest.fn>;
  send: ReturnType<typeof jest.fn>;
}

interface MockKafkaConsumer {
  connect: ReturnType<typeof jest.fn>;
  disconnect: ReturnType<typeof jest.fn>;
  subscribe: ReturnType<typeof jest.fn>;
  run: ReturnType<typeof jest.fn>;
}

interface MockKafkaClient {
  producer: MockKafkaProducer;
  consumer: MockKafkaConsumer;
}

function createMockKafkaClient(): MockKafkaClient {
  return {
    producer: {
      connect: jest.fn(async () => undefined),
      disconnect: jest.fn(async () => undefined),
      send: jest.fn(async () => undefined),
    },
    consumer: {
      connect: jest.fn(async () => undefined),
      disconnect: jest.fn(async () => undefined),
      subscribe: jest.fn(async () => undefined),
      run: jest.fn(() => Promise.resolve()),
    },
  };
}

export {
  TestGatewayBrokerAdapter,
  createGatewayIncomingMessage,
  createMockAmqpChannel,
  createMockAmqpConnection,
  createMockGateway,
  createMockKafkaClient,
  createValidBrokerEnvelope,
};
export type {
  MockAmqpChannel,
  MockAmqpConnection,
  MockGateway,
  MockKafkaClient,
  MockKafkaConsumer,
  MockKafkaProducer,
  TestAdapterHooks,
};
