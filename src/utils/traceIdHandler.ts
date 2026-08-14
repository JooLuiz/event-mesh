import type { EventMeshMessage } from "../typing/types.js";

const handleMessageTraceId = (
  message: EventMeshMessage,
  assignMessageTraceId: boolean,
  traceIdFactory: () => string,
): EventMeshMessage => {
  if (!assignMessageTraceId) return message;

  if (message.traceId !== undefined) return message;

  return { ...message, traceId: traceIdFactory() };
};

export { handleMessageTraceId };
