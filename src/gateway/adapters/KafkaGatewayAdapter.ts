import { Kafka, type Consumer, type KafkaConfig, type Producer } from "kafkajs";
import { BaseGatewayBrokerAdapter } from "./BaseGatewayBrokerAdapter.js";
import { parseBrokerEnvelope } from "./BrokerMessageEnvelope.js";
import type {
  BaseGatewayBrokerAdapterOptions,
  BrokerMessageEnvelope,
} from "../typings/gatewayTypes.js";

export interface KafkaGatewayAdapterOptions extends BaseGatewayBrokerAdapterOptions {
  kafkaConfig: KafkaConfig;
  consumerGroupId: string;
  outboundTopic: string;
  inboundTopic?: string;
  fromBeginning?: boolean;
  partitionKeyFactory?: (envelope: BrokerMessageEnvelope) => string;
}

export class KafkaGatewayAdapter extends BaseGatewayBrokerAdapter {
  // Readonly Props
  private readonly options: KafkaGatewayAdapterOptions;
  private readonly kafka: Kafka;
  private readonly producer: Producer;
  private readonly consumer: Consumer;

  // Private Props
  private brokerConnected = false;
  private inboundEnvelopeHandler:
    | ((envelope: BrokerMessageEnvelope) => Promise<void>)
    | null = null;
  private consumerRunTask: Promise<void> | null = null;

  constructor(options: KafkaGatewayAdapterOptions) {
    super(options);
    this.options = options;
    this.kafka = new Kafka(options.kafkaConfig);
    this.producer = this.kafka.producer();
    this.consumer = this.kafka.consumer({
      groupId: options.consumerGroupId,
    });
  }

  // Protected Functions
  protected connectBroker = async (): Promise<void> => {
    await this.producer.connect();
    await this.consumer.connect();

    await this.consumer.subscribe({
      topic: this.options.inboundTopic ?? this.options.outboundTopic,
      fromBeginning: this.options.fromBeginning ?? false,
    });

    this.brokerConnected = true;
  };

  protected startBrokerConsumer = async (
    onEnvelope: (envelope: BrokerMessageEnvelope) => Promise<void>,
  ): Promise<void> => {
    this.inboundEnvelopeHandler = onEnvelope;

    this.consumerRunTask = this.consumer.run({
      eachMessage: async ({ message }) => {
        const rawValue = message.value?.toString("utf-8");

        if (!rawValue) {
          return;
        }

        const parsedEnvelope = parseBrokerEnvelope(rawValue);

        if (!parsedEnvelope) {
          this.notifyError(
            "brokerToGateway",
            new Error("Invalid BrokerEnvelope received from Kafka."),
          );
          return;
        }

        if (!this.inboundEnvelopeHandler) {
          return;
        }

        await this.inboundEnvelopeHandler(parsedEnvelope);
      },
    });

    this.consumerRunTask.catch((error) => {
      this.notifyError("brokerToGateway", error);
    });
  };

  protected publishEnvelopeToBroker = async (
    envelope: BrokerMessageEnvelope,
  ): Promise<void> => {
    const partitionKey =
      this.options.partitionKeyFactory?.(envelope) ?? envelope.topic;

    await this.producer.send({
      topic: this.options.outboundTopic,
      messages: [
        {
          key: partitionKey,
          value: JSON.stringify(envelope),
          headers: {
            bridgeSource: envelope.bridgeSource,
            sourceClientId: envelope.sourceClientId ?? "",
            targetClientId: envelope.targetClientId ?? "",
          },
        },
      ],
    });
  };

  protected disconnectBroker = async (): Promise<void> => {
    if (!this.brokerConnected) {
      return;
    }

    await this.consumer.disconnect();
    await this.producer.disconnect();

    this.brokerConnected = false;
    this.inboundEnvelopeHandler = null;
    this.consumerRunTask = null;
  };
}
