import {
  afterEach,
  beforeEach,
  describe,
  expect,
  it,
  jest,
} from "@jest/globals";
import { DEFAULT_INVALID_MESSAGE_ERROR } from "../../../constants/shared.constants.js";
import { INCOMING_MESSAGE_ERROR } from "../../constants/mesh.constants.js";
import { registerSubscriber } from "../../../utils/registerSubscriber.js";
import type { EventMeshMessage } from "../../../typing/types.js";
import type {
  DeliveryScheduler,
  EventMeshCallback,
  EventMeshSubscribers,
} from "../../typings/meshTypes.js";
import {
  handleIncomingMessage,
  triggerMessageToSubscribers,
} from "../messageHandler.js";

function createTestMessage(
  overrides: Partial<EventMeshMessage> = {},
): EventMeshMessage {
  return {
    scope: "local",
    topic: "orders.created",
    event: "orderCreated",
    payload: { id: 1 },
    broadcastToPeers: false,
    timestamp: Date.now(),
    origin: "mesh",
    ...overrides,
  };
}

function createValidRawMessage(
  overrides: Partial<EventMeshMessage> = {},
): string {
  return JSON.stringify(createTestMessage(overrides));
}

function createDeliverySchedulerMock(): DeliveryScheduler {
  return {
    scheduleDelivery: jest.fn(),
    clear: jest.fn(),
  };
}

const TEST_TRACE_ID_FACTORY = (): string => "test-trace-id";

describe("mesh messageHandler", () => {
  let consoleErrorSpy: ReturnType<typeof jest.spyOn>;

  beforeEach(() => {
    consoleErrorSpy = jest.spyOn(console, "error").mockImplementation(() => {});
  });

  afterEach(() => {
    consoleErrorSpy.mockRestore();
    jest.restoreAllMocks();
    jest.resetModules();
  });

  describe("triggerMessageToSubscribers", () => {
    it("returns early when there are no matching callbacks", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const message = createTestMessage();

      triggerMessageToSubscribers(message, subscribers, deliveryScheduler);

      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
    });

    it("schedules delivery when matching callbacks exist", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const callback = jest.fn<EventMeshCallback>();
      const message = createTestMessage();

      registerSubscriber(
        subscribers,
        message.topic,
        message.event,
        callback,
      );

      triggerMessageToSubscribers(message, subscribers, deliveryScheduler);

      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledTimes(1);
      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledWith(
        message,
        expect.any(Set),
      );
    });

    it("returns early when getSubscribersToBeTriggered returns a nullish value", async () => {
      jest.resetModules();
      jest.unstable_mockModule("../../../utils/getSubscribers.js", () => ({
        getSubscribersToBeTriggered: jest.fn(() => null),
      }));

      const { triggerMessageToSubscribers: mockedTriggerMessageToSubscribers } =
        await import("../messageHandler.js");
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();

      mockedTriggerMessageToSubscribers(
        createTestMessage(),
        subscribers,
        deliveryScheduler,
      );

      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../../utils/getSubscribers.js");
    });
  });

  describe("handleIncomingMessage", () => {
    it("logs an error and returns when rawData is not a valid string", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const invalidRawData = new ArrayBuffer(8);

      handleIncomingMessage(
        invalidRawData,
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        DEFAULT_INVALID_MESSAGE_ERROR,
        invalidRawData,
      );
      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
    });

    it("logs an error and returns when rawData is an empty string", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();

      handleIncomingMessage(
        "",
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        DEFAULT_INVALID_MESSAGE_ERROR,
        "",
      );
      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
    });

    it("logs an error and returns when message validation fails", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();

      handleIncomingMessage(
        "{ invalid json",
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        INCOMING_MESSAGE_ERROR,
        expect.any(String),
      );
      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
    });

    it("returns silently when validation succeeds without a typed message", async () => {
      jest.resetModules();
      jest.unstable_mockModule("../../../utils/shared.validations.js", () => ({
        isValidString: (value: unknown): value is string =>
          typeof value === "string" && value.trim().length > 0,
        validateIncomingMessage: jest.fn(() => ({ isValid: true })),
      }));

      const { handleIncomingMessage: mockedHandleIncomingMessage } =
        await import("../messageHandler.js");
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();

      mockedHandleIncomingMessage(
        createValidRawMessage(),
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../../utils/shared.validations.js");
    });

    it("schedules delivery for a valid incoming message with matching subscribers", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const callback = jest.fn<EventMeshCallback>();

      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createValidRawMessage(),
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(consoleErrorSpy).not.toHaveBeenCalled();
      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledTimes(1);
    });

    it("logs an error when validateIncomingMessage throws", async () => {
      jest.resetModules();
      const validationError = new Error("validation exploded");
      jest.unstable_mockModule("../../../utils/shared.validations.js", () => ({
        isValidString: (value: unknown): value is string =>
          typeof value === "string" && value.trim().length > 0,
        validateIncomingMessage: jest.fn(() => {
          throw validationError;
        }),
      }));

      const { handleIncomingMessage: mockedHandleIncomingMessage } =
        await import("../messageHandler.js");
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();

      mockedHandleIncomingMessage(
        createValidRawMessage(),
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(consoleErrorSpy).toHaveBeenCalledWith(
        INCOMING_MESSAGE_ERROR,
        validationError,
      );
      expect(deliveryScheduler.scheduleDelivery).not.toHaveBeenCalled();
      jest.unstable_unmockModule("../../../utils/shared.validations.js");
    });

    it("does not assign a traceId when assignMessageTraceId is false", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const callback = jest.fn<EventMeshCallback>();

      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createValidRawMessage(),
        subscribers,
        deliveryScheduler,
        false,
        TEST_TRACE_ID_FACTORY,
      );

      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledTimes(1);
      const scheduledMessage = (
        deliveryScheduler.scheduleDelivery as jest.Mock
      ).mock.calls[0]?.[0] as EventMeshMessage;
      expect(scheduledMessage.topic).toBe("orders.created");
      expect(scheduledMessage.event).toBe("orderCreated");
      expect(scheduledMessage.traceId).toBeUndefined();
    });

    it("assigns a generated traceId when assignMessageTraceId is true", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const callback = jest.fn<EventMeshCallback>();

      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createValidRawMessage(),
        subscribers,
        deliveryScheduler,
        true,
        () => "generated-mesh-trace",
      );

      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledWith(
        expect.objectContaining({
          topic: "orders.created",
          event: "orderCreated",
          traceId: "generated-mesh-trace",
        }),
        expect.any(Set),
      );
    });

    it("preserves an existing traceId when assignMessageTraceId is true", () => {
      const deliveryScheduler = createDeliverySchedulerMock();
      const subscribers: EventMeshSubscribers = new Map();
      const callback = jest.fn<EventMeshCallback>();

      registerSubscriber(subscribers, "orders.created", "orderCreated", callback);

      handleIncomingMessage(
        createValidRawMessage({ traceId: "existing-mesh-trace" }),
        subscribers,
        deliveryScheduler,
        true,
        () => "generated-mesh-trace",
      );

      expect(deliveryScheduler.scheduleDelivery).toHaveBeenCalledWith(
        expect.objectContaining({
          traceId: "existing-mesh-trace",
        }),
        expect.any(Set),
      );
    });
  });
});
