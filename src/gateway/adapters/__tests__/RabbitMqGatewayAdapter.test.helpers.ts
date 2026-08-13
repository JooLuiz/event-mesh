import type { ConsumeMessage } from "amqplib";
import type { BrokerMessageEnvelope } from "../../typings/gatewayTypes.js";
import type { RabbitMqGatewayAdapter } from "../RabbitMqGatewayAdapter.js";

interface MockEventEmitter {
  on: {
    mock: {
      calls: [string, (...args: unknown[]) => void][];
    };
  };
}

interface RabbitMqAdapterInternals {
  channel: unknown;
  connection: unknown;
  inboundEnvelopeHandler:
    | ((envelope: BrokerMessageEnvelope) => Promise<void>)
    | null;
  reconnectTimeout: NodeJS.Timeout | null;
}

function getAdapterInternals(
  adapter: RabbitMqGatewayAdapter,
): RabbitMqAdapterInternals {
  return adapter as unknown as RabbitMqAdapterInternals;
}

function getRegisteredHandler(
  emitter: MockEventEmitter,
  event: string,
): ((...args: unknown[]) => void) | undefined {
  return emitter.on.mock.calls.find(
    ([registeredEvent]) => registeredEvent === event,
  )?.[1];
}

function createConsumeMessage(content: string): ConsumeMessage {
  return {
    content: Buffer.from(content, "utf-8"),
  } as ConsumeMessage;
}

async function flushPromises(iterations = 5): Promise<void> {
  for (let index = 0; index < iterations; index += 1) {
    await Promise.resolve();
  }
}

export {
  createConsumeMessage,
  flushPromises,
  getAdapterInternals,
  getRegisteredHandler,
};
export type { MockEventEmitter, RabbitMqAdapterInternals };
