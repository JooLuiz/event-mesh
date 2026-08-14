import { describe, expect, it } from "@jest/globals";
import {
  createBrokerEnvelopeFromGatewayMessage,
  parseBrokerEnvelope,
} from "../BrokerMessageEnvelope.js";
import { createGatewayIncomingMessage } from "./adapter.test.helpers.js";

describe("BrokerMessageEnvelope", () => {
  describe("createBrokerEnvelopeFromGatewayMessage", () => {
    it("maps gateway incoming message fields into a broker envelope", () => {
      const incomingMessage = createGatewayIncomingMessage({
        sourceClientId: "client-42",
        topic: "inventory.updated",
        event: "stockChanged",
        payload: { qty: 10 },
        broadcastToPeers: true,
        timestamp: 1234567890,
        origin: "gateway",
      });

      expect(
        createBrokerEnvelopeFromGatewayMessage(incomingMessage, "rabbit-bridge"),
      ).toEqual({
        topic: "inventory.updated",
        event: "stockChanged",
        payload: { qty: 10 },
        timestamp: 1234567890,
        broadcastToPeers: true,
        origin: "gateway",
        sourceClientId: "client-42",
        bridgeSource: "rabbit-bridge",
        traceId: undefined,
      });
    });

    it("copies traceId from the gateway incoming message onto the envelope", () => {
      const incomingMessage = createGatewayIncomingMessage({
        sourceClientId: "client-42",
        traceId: "trace-abc",
      });

      expect(
        createBrokerEnvelopeFromGatewayMessage(incomingMessage, "rabbit-bridge"),
      ).toEqual(
        expect.objectContaining({
          sourceClientId: "client-42",
          bridgeSource: "rabbit-bridge",
          traceId: "trace-abc",
        }),
      );
    });
  });

  describe("parseBrokerEnvelope", () => {
    it("parses a valid envelope with optional fields", () => {
      const envelope = {
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
        timestamp: Date.now(),
        broadcastToPeers: false,
        origin: "mesh",
        sourceClientId: "client-1",
        targetClientId: "client-2",
        bridgeSource: "kafka-bridge",
        traceId: "trace-123",
      };

      expect(parseBrokerEnvelope(JSON.stringify(envelope))).toEqual(envelope);
    });

    it("parses a valid envelope without optional fields", () => {
      const envelope = {
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
        timestamp: Date.now(),
        broadcastToPeers: true,
        origin: "gateway",
        bridgeSource: "kafka-bridge",
      };

      expect(parseBrokerEnvelope(JSON.stringify(envelope))).toEqual(envelope);
    });

    it.each([
      ["invalid json", "{ not-json"],
      ["non-object json", JSON.stringify("string-value")],
      [
        "missing topic",
        JSON.stringify({
          event: "orderCreated",
          payload: {},
          timestamp: 1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
        }),
      ],
      [
        "invalid payload",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: "invalid",
          timestamp: 1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
        }),
      ],
      [
        "invalid timestamp",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: {},
          timestamp: -1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
        }),
      ],
      [
        "invalid origin",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: {},
          timestamp: 1,
          broadcastToPeers: false,
          origin: "invalid",
          bridgeSource: "bridge",
        }),
      ],
      [
        "invalid sourceClientId",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: {},
          timestamp: 1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
          sourceClientId: "",
        }),
      ],
      [
        "invalid targetClientId",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: {},
          timestamp: 1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
          targetClientId: "",
        }),
      ],
      [
        "invalid traceId",
        JSON.stringify({
          topic: "orders.created",
          event: "orderCreated",
          payload: {},
          timestamp: 1,
          broadcastToPeers: false,
          origin: "mesh",
          bridgeSource: "bridge",
          traceId: "",
        }),
      ],
    ])("returns null for %s", (_label, serializedEnvelope) => {
      expect(parseBrokerEnvelope(serializedEnvelope)).toBeNull();
    });
  });
});
