import amqp, {
  type ChannelModel,
  type Channel,
  type ConsumeMessage,
  type Options,
} from "amqplib";

import { BaseGatewayBrokerAdapter } from "./BaseGatewayBrokerAdapter.js";

import { parseBrokerEnvelope } from "./BrokerMessageEnvelope.js";

import type {
  BaseGatewayBrokerAdapterOptions,
  BrokerMessageEnvelope,
} from "../typings/gatewayTypes.js";
import { MULTI_WORD_WILDCARD } from "../../constants/shared.constants.js";
import {
  RABBITMQ_CONNECTION_LOST,
  RABBITMQ_CONNECTION_RECOVERED,
  RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY,
  RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY,
  DEFAULT_DLX_NAME,
  DEFAULT_DLQ_NAME,
} from "../constants/gateway.constants.js";

type ExchangeType = "topic" | "direct" | "fanout" | "headers";

interface NormalizedRabbitMqOptions extends RabbitMqGatewayAdapterOptions {
  inboundRoutingKeyPattern: string;
  exchangeType: ExchangeType;
  prefetchCount: number;
  requeueOnConsumerError: boolean;
}

export interface RabbitMqGatewayAdapterOptions extends BaseGatewayBrokerAdapterOptions {
  connectionUrl: string;
  exchangeName: string;
  inboundQueueName: string;
  inboundRoutingKeyPattern?: string;
  exchangeType?: ExchangeType;
  prefetchCount?: number;
  assertExchangeOptions?: Options.AssertExchange;
  assertQueueOptions?: Options.AssertQueue;
  outboundRoutingKeyFactory?: (envelope: BrokerMessageEnvelope) => string;
  requeueOnConsumerError?: boolean;
  sendDeadMessagesToDLX?: boolean;
  deadLetterExchangeName?: string;
  deadLetterQueueName?: string;
  deadLetterRoutingKey?: string;
  maxRetries?: number;
}

export class RabbitMqGatewayAdapter extends BaseGatewayBrokerAdapter {
  // Readonly Props
  private readonly options: NormalizedRabbitMqOptions;

  // Private Props
  private connection: ChannelModel | null = null;
  private channel: Channel | null = null;
  private consumerTag: string | null = null;
  private isDisconnecting = false;
  private isReconnecting = false;
  private reconnectTimeout: NodeJS.Timeout | null = null;
  private inboundEnvelopeHandler:
    | ((envelope: BrokerMessageEnvelope) => Promise<void>)
    | null = null;

  constructor(options: RabbitMqGatewayAdapterOptions) {
    super(options);
    this.options = {
      ...options,
      inboundRoutingKeyPattern:
        options.inboundRoutingKeyPattern ?? MULTI_WORD_WILDCARD,
      exchangeType: options.exchangeType ?? "topic",

      prefetchCount: options.prefetchCount ?? 100,
      requeueOnConsumerError: options.requeueOnConsumerError ?? false,
    };
  }

  // Private Functions

  private getRequiredChannel = (): Channel => {
    if (!this.channel) {
      throw new Error("RabbitMQ channel is not initialized.");
    }
    return this.channel;
  };

  private processConsumedMessage = async (
    message: ConsumeMessage,
  ): Promise<void> => {
    const channel = this.getRequiredChannel();
    const serializedEnvelope = message.content.toString("utf-8");
    const parsedEnvelope = parseBrokerEnvelope(serializedEnvelope);

    if (!parsedEnvelope) {
      this.notifyError(
        "brokerToGateway",
        new Error("Invalid BrokerEnvelope received from RabbitMQ."),
      );
      channel.ack(message);
      return;
    }

    if (!this.inboundEnvelopeHandler) {
      channel.nack(message, false, this.options.requeueOnConsumerError);
      return;
    }

    try {
      await this.inboundEnvelopeHandler(parsedEnvelope);
      channel.ack(message);
    } catch (error) {
      this.notifyError("brokerToGateway", error);
      channel.nack(message, false, this.options.requeueOnConsumerError);
    }
  };

  private handleBrokerDisconnect = async (): Promise<void> => {
    if (this.isReconnecting) return;
    this.isReconnecting = true;

    this.isDisconnecting = true;
    try {
      if (this.channel) {
        await this.channel.close().catch(() => {});
        this.channel = null;
      }
      if (this.connection) {
        await this.connection.close().catch(() => {});
        this.connection = null;
      }
    } finally {
      this.isDisconnecting = false;
    }

    const retryDelayMs = 5000;
    this.notifyError(
      "brokerToGateway",
      new Error(RABBITMQ_CONNECTION_LOST(retryDelayMs)),
    );

    this.reconnectTimeout = setTimeout(async () => {
      try {
        await this.connectBroker();

        if (this.inboundEnvelopeHandler) {
          await this.startBrokerConsumer(this.inboundEnvelopeHandler);
        }

        this.isReconnecting = false;
        this.reconnectTimeout = null;
        this.notifyError(
          "brokerToGateway",
          new Error(RABBITMQ_CONNECTION_RECOVERED),
        );
      } catch (error) {
        this.isReconnecting = false;
        this.reconnectTimeout = null;
        void this.handleBrokerDisconnect();
      }
    }, retryDelayMs);
  };

  // Protected Functions
  protected connectBroker = async (): Promise<void> => {
    this.isDisconnecting = false;

    const connection = await amqp.connect(this.options.connectionUrl);

    connection.on("error", (error) => {
      if (this.isDisconnecting) return;
      this.notifyError("brokerToGateway", error);
      void this.handleBrokerDisconnect();
    });

    connection.on("close", () => {
      if (this.isDisconnecting) return;
      this.notifyError(
        "brokerToGateway",
        new Error(RABBITMQ_CONNECTION_CLOSED_UNEXPECTLY),
      );
      void this.handleBrokerDisconnect();
    });

    const channel = await connection.createChannel();

    channel.on("error", (error) => {
      if (this.isDisconnecting) return;
      this.notifyError("brokerToGateway", error);
      void this.handleBrokerDisconnect();
    });

    channel.on("close", () => {
      if (this.isDisconnecting) return;
      this.notifyError("brokerToGateway", RABBITMQ_CHANNEL_CLOSED_UNEXPECTLY);
      void this.handleBrokerDisconnect();
    });

    await channel.assertExchange(
      this.options.exchangeName,
      this.options.exchangeType,
      { durable: true, ...this.options.assertExchangeOptions },
    );

    const queueArguments: Record<string, unknown> = {};

    if (this.options.sendDeadMessagesToDLX) {
      const dlxName = this.options.deadLetterExchangeName ?? DEFAULT_DLX_NAME;
      const dlqName = this.options.deadLetterQueueName ?? DEFAULT_DLQ_NAME;
      const dlRoutingKey =
        this.options.deadLetterRoutingKey ?? MULTI_WORD_WILDCARD;

      await channel.assertExchange(dlxName, "direct", { durable: true });
      await channel.assertQueue(dlqName, { durable: true });
      await channel.bindQueue(dlqName, dlxName, dlRoutingKey);

      queueArguments["x-dead-letter-exchange"] = dlxName;
      queueArguments["x-dead-letter-routing-key"] = dlRoutingKey;
    }

    await channel.assertQueue(this.options.inboundQueueName, {
      durable: true,
      ...this.options.assertQueueOptions,
      arguments: {
        ...this.options.assertQueueOptions?.arguments,
        ...queueArguments,
      },
    });

    await channel.bindQueue(
      this.options.inboundQueueName,
      this.options.exchangeName,
      this.options.inboundRoutingKeyPattern,
    );

    await channel.prefetch(this.options.prefetchCount);

    this.connection = connection;
    this.channel = channel;
  };

  protected startBrokerConsumer = async (
    onEnvelope: (envelope: BrokerMessageEnvelope) => Promise<void>,
  ): Promise<void> => {
    const channel = this.getRequiredChannel();

    this.inboundEnvelopeHandler = onEnvelope;

    const consumeResult = await channel.consume(
      this.options.inboundQueueName,
      (message) => {
        if (!message) {
          return;
        }
        void this.processConsumedMessage(message);
      },
      { noAck: false },
    );

    this.consumerTag = consumeResult.consumerTag;
  };

  protected publishEnvelopeToBroker = async (
    envelope: BrokerMessageEnvelope,
  ): Promise<void> => {
    const channel = this.getRequiredChannel();
    const routingKey =
      this.options.outboundRoutingKeyFactory?.(envelope) ?? envelope.topic;
    const serializedEnvelope = JSON.stringify(envelope);

    const canContinue = channel.publish(
      this.options.exchangeName,
      routingKey,
      Buffer.from(serializedEnvelope, "utf-8"),
      {
        contentType: "application/json",
        persistent: true,
        timestamp: envelope.timestamp,
        messageId: envelope.traceId,
        headers: {
          bridgeSource: envelope.bridgeSource,
          sourceClientId: envelope.sourceClientId ?? "",
          targetClientId: envelope.targetClientId ?? "",
        },
      },
    );

    if (!canContinue) {
      await new Promise<void>((resolve, reject) => {
        const onDrain = () => {
          channel.removeListener("error", onError);
          resolve();
        };
        const onError = (error: Error) => {
          channel.removeListener("drain", onDrain);
          reject(error);
        };
        channel.once("drain", onDrain);
        channel.once("error", onError);
      });
    }
  };

  protected disconnectBroker = async (): Promise<void> => {
    this.isDisconnecting = true;

    if (this.reconnectTimeout) {
      clearTimeout(this.reconnectTimeout);
      this.reconnectTimeout = null;
    }
    this.isReconnecting = false;

    if (this.channel && this.consumerTag) {
      await this.channel.cancel(this.consumerTag);
      this.consumerTag = null;
    }

    if (this.channel) {
      await this.channel.close();
      this.channel = null;
    }

    if (this.connection) {
      await this.connection.close();
      this.connection = null;
    }

    this.inboundEnvelopeHandler = null;
    this.isDisconnecting = false;
  };
}
