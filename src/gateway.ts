import { EventMeshGateway } from "./gateway/EventMeshGateway.js";
import type {
  EventMeshGatewayConfig,
  GatewayIncomingMessage,
  GatewayPublishInput,
  GatewaySubscriberCallback,
} from "./gateway/typings/gatewayTypes.js";
import type { EventMeshPayload } from "./typing/types.js";
import { GATEWAY_CONFIGURE_AFTER_INITIALIZATION } from "./utils/constants.js";

let gatewayOptions: EventMeshGatewayConfig | undefined;
let initialized = false;
let cachedInstance: EventMeshGateway | null = null;

function configureGateway(options: EventMeshGatewayConfig): void {
  if (initialized) {
    throw new Error(GATEWAY_CONFIGURE_AFTER_INITIALIZATION);
  }
  gatewayOptions = options;
}

function getGateway(): EventMeshGateway {
  initialized = true;
  cachedInstance ??= EventMeshGateway.getInstance(gatewayOptions);
  return cachedInstance;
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
};
export default gateway;
export { EventMeshGateway, configureGateway };
