import { GATEWAY_CONFIGURE_AFTER_INITIALIZATION } from "./gateway/constants/gateway.constants.js";
import { EventMeshGateway } from "./gateway/EventMeshGateway.js";
import type {
  AuthenticateConnection,
  AuthorizeMessage,
  EventMeshGatewayConfig,
  GatewayConnectionContext,
  GatewayCredential,
  GatewayIncomingMessage,
  GatewayIncomingMessageWithClientId,
  GatewayPublishInput,
  GatewayReplyInput,
  GatewaySubscriberCallback,
} from "./gateway/typings/gatewayTypes.js";
import { validateEventGatewayConfigs } from "./gateway/utils/gateway.validations.js";
import type { EventMeshPayload } from "./typing/types.js";

let gatewayOptions: EventMeshGatewayConfig | undefined;
let initialized = false;

function resetGatewayModuleState(): void {
  initialized = false;
}

EventMeshGateway.setOnInstanceDestroyed(resetGatewayModuleState);

function getGateway(): EventMeshGateway {
  initialized = true;
  return EventMeshGateway.getInstance(gatewayOptions);
}

function configureGateway(options: EventMeshGatewayConfig): void {
  if (initialized) {
    throw new Error(GATEWAY_CONFIGURE_AFTER_INITIALIZATION);
  }
  const hasValidConfigs = validateEventGatewayConfigs(options);
  if (!hasValidConfigs.isValid) throw new Error(hasValidConfigs.errorMessage);
  gatewayOptions = options;
}

const gateway = new Proxy({} as EventMeshGateway, {
  get(_target, prop: keyof EventMeshGateway) {
    const gatewayInstance = getGateway();
    const value = gatewayInstance[prop];

    return typeof value === "function" ? value.bind(gatewayInstance) : value;
  },
});

export type {
  EventMeshGatewayConfig,
  EventMeshPayload,
  GatewayPublishInput,
  GatewaySubscriberCallback,
  GatewayIncomingMessage,
  GatewayIncomingMessageWithClientId,
  GatewayReplyInput,
  GatewayCredential,
  GatewayConnectionContext,
  AuthenticateConnection,
  AuthorizeMessage,
};
export default gateway;
export { EventMeshGateway, configureGateway };
