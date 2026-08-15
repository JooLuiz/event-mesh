import { BRIDGED_SOURCE_MUST_NOT_BE_EMPTY } from "../constants/gateway.constants.js";
import { EventMeshGateway } from "../EventMeshGateway.js";
import type {
  AdapterErrorContext,
  AdapterErrorPhase,
  BaseGatewayBrokerAdapterOptions,
  BrokerMessageEnvelope,
  GatewayBridge,
  GatewayIncomingMessageWithClientId,
} from "../typings/gatewayTypes.js";
import { createBrokerEnvelopeFromGatewayMessage } from "./BrokerMessageEnvelope.js";

export interface GatewayBrokerAdapter {
  start(): Promise<void>;
  stop(): Promise<void>;
}

export abstract class BaseGatewayBrokerAdapter implements GatewayBrokerAdapter {
  // Readonly Props
  protected readonly gateway: GatewayBridge;
  private readonly bridgeSource: string;
  private readonly ownsGatewayLifecycle: boolean;
  private readonly gatewayTopicPattern: string;
  private readonly gatewayEventPattern: string;
  private readonly onError?: (context: AdapterErrorContext) => void;

  // Private Props
  private unsubscribeFromGateway?: () => void;
  private started = false;

  protected constructor(options: BaseGatewayBrokerAdapterOptions) {
    if (options.bridgeSource.trim().length === 0) {
      throw new Error(BRIDGED_SOURCE_MUST_NOT_BE_EMPTY);
    }
    this.bridgeSource = options.bridgeSource;
    this.ownsGatewayLifecycle = options.ownsGatewayLifecycle ?? true;
    this.gatewayTopicPattern = options.gatewayTopicPattern ?? "#";
    this.gatewayEventPattern = options.gatewayEventPattern ?? "*";
    this.onError = options.onError;
    this.gateway =
      options.gatewayInstance ??
      EventMeshGateway.getInstance(options.gatewayConfig);
  }

  // Abstract Functions
  protected abstract connectBroker(): Promise<void>;
  protected abstract disconnectBroker(): Promise<void>;
  protected abstract startBrokerConsumer(
    onEnvelope: (envelope: BrokerMessageEnvelope) => Promise<void>,
  ): Promise<void>;
  protected abstract publishEnvelopeToBroker(
    envelope: BrokerMessageEnvelope,
  ): Promise<void>;

  // Protected Functions
  protected notifyError = (phase: AdapterErrorPhase, error: unknown): void => {
    if (this.onError) {
      this.onError({ phase, error });
    } else {
      console.error(
        `An Error Happened in phase ${phase} in the connection between gateway and broker, error details: ${error}`,
      );
    }
  };

  protected forwardEnvelopeToGateway = async (
    envelope: BrokerMessageEnvelope,
  ): Promise<void> => {
    if (envelope.bridgeSource === this.bridgeSource) {
      return;
    }

    this.gateway.publish({
      topic: envelope.topic,
      event: envelope.event,
      payload: envelope.payload,
      targetClientId: envelope.targetClientId,
      traceId: envelope.traceId,
    });
  };

  // Private Functions
  private handleGatewayMessage = async (
    incomingMessage: GatewayIncomingMessageWithClientId,
  ): Promise<void> => {
    try {
      const envelope = createBrokerEnvelopeFromGatewayMessage(
        incomingMessage,
        this.bridgeSource,
      );
      await this.publishEnvelopeToBroker(envelope);
    } catch (error) {
      this.notifyError("gatewayToBroker", error);
    }
  };

  private handleInboundBrokerEnvelope = async (
    envelope: BrokerMessageEnvelope,
  ): Promise<void> => {
    try {
      await this.forwardEnvelopeToGateway(envelope);
    } catch (error) {
      this.notifyError("brokerToGateway", error);
      throw error;
    }
  };

  private safeDisconnectBroker = async (): Promise<void> => {
    try {
      await this.disconnectBroker();
    } catch (error) {
      this.notifyError("stop", error);
    }
  };

  private safeStopGateway = async (): Promise<void> => {
    try {
      await this.gateway.stop();
    } catch (error) {
      this.notifyError("stop", error);
    }
  };

  // Public Functions
  public start = async (): Promise<void> => {
    if (this.started) return;
    let gatewayStartedByThisCall = false;
    try {
      if (this.ownsGatewayLifecycle) {
        await this.gateway.start();
        gatewayStartedByThisCall = true;
      }

      await this.connectBroker();

      this.unsubscribeFromGateway = this.gateway.subscribe(
        this.gatewayTopicPattern,
        this.gatewayEventPattern,
        async (incomingMessage) =>
          await this.handleGatewayMessage(incomingMessage),
      );

      await this.startBrokerConsumer(async (envelope) => {
        await this.handleInboundBrokerEnvelope(envelope);
      });

      this.started = true;
    } catch (error) {
      this.notifyError("start", error);

      if (this.unsubscribeFromGateway) {
        this.unsubscribeFromGateway();
        this.unsubscribeFromGateway = undefined;
      }

      await this.safeDisconnectBroker();

      if (gatewayStartedByThisCall) {
        await this.safeStopGateway();
      }

      throw error;
    }
  };

  public stop = async (): Promise<void> => {
    if (!this.started) return;

    const stopErrors: unknown[] = [];

    if (this.unsubscribeFromGateway) {
      this.unsubscribeFromGateway();
      this.unsubscribeFromGateway = undefined;
    }

    try {
      await this.disconnectBroker();
    } catch (error) {
      this.notifyError("stop", error);
      stopErrors.push(error);
    }

    if (this.ownsGatewayLifecycle) {
      try {
        await this.gateway.stop();
      } catch (error) {
        this.notifyError("stop", error);
        stopErrors.push(error);
      }
    }
    this.started = false;

    if (stopErrors.length > 0) {
      throw stopErrors[0];
    }
  };
}
