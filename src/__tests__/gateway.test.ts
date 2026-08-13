import { afterEach, describe, expect, it, jest } from "@jest/globals";
import {
  GATEWAY_CONFIGURE_AFTER_INITIALIZATION,
  INVALID_PEER_REBROADCAST_POLICY,
} from "../gateway/constants/gateway.constants.js";
import { resetGatewaySingleton } from "../gateway/__tests__/EventMeshGateway.test.helpers.js";

describe("gateway entry module", () => {
  afterEach(async () => {
    await resetGatewaySingleton();
    jest.resetModules();
  });

  it("exports EventMeshGateway and configureGateway", async () => {
    const gatewayModule = await import("../gateway.js");

    expect(gatewayModule.EventMeshGateway).toBeDefined();
    expect(gatewayModule.configureGateway).toBeDefined();
    expect(gatewayModule.default).toBeDefined();
  });

  it("applies configureGateway options when the proxy is first used", async () => {
    jest.resetModules();
    const gatewayPort = 32000 + Math.floor(Math.random() * 1000);
    const { default: gateway, configureGateway } = await import("../gateway.js");

    configureGateway({ gatewayPort, peerRebroadcastPolicy: "never" });

    await gateway.start();
    await gateway.stop();

    expect(gateway.subscribe).toBeDefined();
  });

  it("throws when configureGateway is called after the proxy initializes the gateway", async () => {
    jest.resetModules();
    const gatewayPort = 32000 + Math.floor(Math.random() * 1000);
    const { default: gateway, configureGateway } = await import("../gateway.js");

    configureGateway({ gatewayPort });
    gateway.subscribe("orders.created", "orderCreated", jest.fn());

    expect(() =>
      configureGateway({ peerRebroadcastPolicy: "never" }),
    ).toThrow(GATEWAY_CONFIGURE_AFTER_INITIALIZATION);
  });

  it("throws when configureGateway receives invalid configuration", async () => {
    jest.resetModules();
    const { configureGateway } = await import("../gateway.js");

    expect(() =>
      configureGateway({ peerRebroadcastPolicy: "invalid" as "never" }),
    ).toThrow(INVALID_PEER_REBROADCAST_POLICY);
  });

  it("binds gateway instance methods so they keep the correct this context", async () => {
    jest.resetModules();
    const gatewayPort = 32000 + Math.floor(Math.random() * 1000);
    const { default: gateway, configureGateway } = await import("../gateway.js");

    configureGateway({ gatewayPort });

    const boundStart = gateway.start;
    const boundStop = gateway.stop;

    await boundStart();
    await boundStop();
  });

  it("returns non-function property access results from the proxy", async () => {
    jest.resetModules();
    const gatewayPort = 32000 + Math.floor(Math.random() * 1000);
    const { default: gateway, configureGateway } = await import("../gateway.js");

    configureGateway({ gatewayPort });

    expect(
      (gateway as unknown as Record<string, unknown>).nonExistentProperty,
    ).toBeUndefined();
  });
});
