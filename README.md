# Event Mesh

Event Mesh is a library focused on event-based communication between front-end modules and between the front-end and the backend via WebSocket. The library is composed of two parts that can and should be implemented separately: the front-end module (the `mesh`) and the backend module (the `gateway`).

The primary focus of this library is guaranteeing a standardized way to communicate in micro front-end projects. Academic literature indicates that inter-module communication in this architecture, along with backend integration, are two relevant challenges this library aims to mitigate.

The `mesh` works similarly to a broker for the front-end of the application: it receives events, may queue them, and delivers them to subscribers.

The `gateway` receives messages from the `mesh` and forwards them to configured targets, and receives messages from a target and forwards them to the front-end `mesh`. The vanilla `gateway` does not manage broker-side queues or retry policies on its own; it is a pass-through for events between clients and the server side.

The `gateway` also ships broker adapters for RabbitMQ and Kafka to integrate Event Mesh with those brokers.

## Installation

```bash
npm install @event-mesh/core
```

There is no root `@event-mesh/core` entrypoint. Import one of the package export paths:

| Entrypoint                    | Main exports                                                    | Optional peer dependency |
| ----------------------------- | --------------------------------------------------------------- | ------------------------ |
| `@event-mesh/core/mesh`             | default `mesh` proxy, `configureMesh`, `EventMesh`              | none                     |
| `@event-mesh/core/gateway`          | default `gateway` proxy, `configureGateway`, `EventMeshGateway` | `ws`                     |
| `@event-mesh/core/gateway/rabbitmq` | `RabbitMqGatewayAdapter`                                        | `amqplib`                |
| `@event-mesh/core/gateway/kafka`    | `KafkaGatewayAdapter`                                           | `kafkajs`                |

Node only loads the modules you import at runtime.

#### WebSocket runtimes (mesh vs gateway)

The usual setup is **browser mesh + Node gateway**. They use different WebSocket implementations on purpose:

| Side      | Role                 | What provides WebSocket                                     | Install `ws`?                                       |
| --------- | -------------------- | ----------------------------------------------------------- | --------------------------------------------------- |
| `mesh`    | WebSocket **client** | The runtime global `WebSocket` (browsers; Node 22+ has one) | **No** — mesh never imports `ws`                    |
| `gateway` | WebSocket **server** | The `ws` package (`WebSocketServer`)                        | **Yes** — required peer when you import the gateway |

Front-end apps that only import `@event-mesh/core/mesh` do not need `ws`. Install `ws` in the Node process that runs `@event-mesh/core/gateway`.

If you run the mesh outside a browser (for example Node without a global `WebSocket`), either use a Node version that exposes global `WebSocket`, or polyfill `globalThis.WebSocket` yourself. The mesh client does not fall back to the `ws` package.

## Usage

Event Mesh follows the publish-subscribe (pub-sub) pattern. What sets this library apart is that server-side subscribers can subscribe to events that come from the front-end and vice versa.

### Getting started

Call `configureMesh` / `configureGateway` **before** the first use of the default `mesh` / `gateway` proxies. Configuration is optional (defaults apply), but after the singleton initializes, calling `configure*` again throws. Prefer starting the gateway before mesh clients connect.

```javascript
import mesh, { configureMesh } from "@event-mesh/core/mesh";
import gateway, { configureGateway } from "@event-mesh/core/gateway";

configureGateway({
  gatewayPort: 3002,
  peerRebroadcastPolicy: "perMessage",
});

configureMesh({
  gatewayUrl: "ws://localhost",
  gatewayPort: 3002,
  enableWebSocket: true,
});

await gateway.start();

const unsubscribeMesh = mesh.subscribe(
  "orders.created",
  "orderCreated",
  (incomingMessage) => {
    handleIncomingMessageFunction(incomingMessage);
  },
);

const unsubscribeGateway = gateway.subscribe(
  "orders.created",
  "orderCreated",
  (incomingMessage) => {
    handleIncomingMessageFunction(incomingMessage);
  },
);

mesh.publish({
  topic: "catalog",
  event: "view",
  payload: { productId },
  scope: "distributed",
  broadcastToPeers: true,
});

gateway.publish({
  topic: "chat.room",
  event: "messageSent",
  payload: { text: "targeted" },
  targetClientId: connectedClientIds[0],
});

// later
unsubscribeMesh();
unsubscribeGateway();
await gateway.stop();
mesh.close();
```

### Lifecycle

| API                              | Side    | Behavior                                                                                                                         |
| -------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `configureMesh(options)`         | mesh    | Stores options for the next singleton init. Must run before first `mesh` use.                                                    |
| `configureGateway(options)`      | gateway | Stores options for the next singleton init. Must run before first `gateway` use.                                                 |
| `gateway.start()`                | gateway | Starts the WebSocket server on `gatewayPort`.                                                                                    |
| `gateway.stop()`                 | gateway | Stops the server, clears connected clients and subscribers, and resets the singleton.                                            |
| `mesh.whenConnected(options?)`   | mesh    | Resolves when the mesh WebSocket reaches `OPEN`; rejects on timeout or manual close. Requires `enableWebSocket: true`.           |
| `mesh.close()`                   | mesh    | Closes the WebSocket client (if any), clears subscribers/schedulers, and resets the singleton.                                   |

When `enableWebSocket` is `true`, the mesh connects to `` `${gatewayUrl}:${gatewayPort}` `` as soon as the singleton is created, using the runtime global `WebSocket` constructor (not the `ws` npm package). Do not put a port inside `gatewayUrl` (for example prefer `ws://localhost` with `gatewayPort: 3002`, not `ws://localhost:3002`).

`mesh.whenConnected()` accepts an optional `{ timeoutMs }` object. `timeoutMs` defaults to `5000` and must be a positive finite number. Await it before starting an operation that expects a mesh reply so the initial WebSocket handshake cannot race the request. It does not guarantee delivery after a later disconnect; keep an HTTP status or recovery path for durable workflows.

```javascript
mesh.subscribe("exports", "completed", handleExportCompleted);

await mesh.whenConnected({ timeoutMs: 5000 });

mesh.publish({
  topic: "exports",
  event: "requested",
  payload: { requestId: "exp-123" },
  scope: "distributed",
});
```

### Securing gateway connections and messages

Gateway authentication happens during the WebSocket HTTP upgrade, before the gateway assigns a `clientId` or accepts any messages. Mesh can obtain a fresh short-lived connection ticket for every initial connection and reconnect; the gateway validates that ticket (or a cookie/header) and stores the returned credential against the server-side connection.

```javascript
import mesh, { configureMesh } from "@event-mesh/core/mesh";
import gateway, { configureGateway } from "@event-mesh/core/gateway";

configureMesh({
  enableWebSocket: true,
  gatewayUrl: "wss://gateway.example.com",
  gatewayPort: 443,
  getConnectionTicket: async () => {
    const response = await fetch("/api/mesh-ticket", {
      credentials: "include",
    });

    return await response.text();
  },
});

configureGateway({
  gatewayPort: 443,
  authenticateConnection: async ({ url }) => {
    const ticket = url.searchParams.get("ticket");
    if (!ticket) return null;

    return await validateAndConsumeTicket(ticket);
    // Example credential: { userId: "user-123", roles: ["customer"] }
  },
  authorizeMessage: ({ credential, message }) => {
    if (!credential) return false;
    if (
      message.topic === "admin" &&
      (!Array.isArray(credential.roles) ||
        !credential.roles.includes("admin"))
    ) {
      return false;
    }

    return true;
  },
});

gateway.subscribe("exports", "requested", async (message) => {
  const userId = message.credential?.userId;
  await createExportForUser(userId, message.payload);
});
```

`authenticateConnection` must return a plain object credential to accept a client. Returning `null`, returning an invalid value, or throwing rejects the upgrade with HTTP `401`. `authorizeMessage` runs after message validation and trace ID assignment, but before peer rebroadcast and gateway subscribers. Returning `false` blocks both paths and reports an error through `onMessageError`.

Authentication is opt-in: without `authenticateConnection`, clients are accepted and gateway subscriber messages have `credential: null`. Mesh tickets alone do not secure the gateway; they must be paired with server-side validation.

Use `wss://` in production. Query tickets can appear in browser history, access logs, proxies, and monitoring, so they must be short-lived, scoped, single-use, and redacted from logs. Prefer secure HttpOnly cookies where your deployment permits them. Never put credentials or user identity in an event payload, and do not forward gateway credentials in broker envelopes.

The gateway is a transport pipe and does not queue or sequence client events. Because authorization may be asynchronous, messages can complete gateway processing out of arrival order. Downstream services should own ordering, idempotency, retries, and state transitions.

## Technical Information

### Message Format

Wire and mesh messages are plain JSON objects. Core fields:

| Property           | Type                         | Default Value                                    | Mandatory | Comments                                                                                                                                                                          |
| ------------------ | ---------------------------- | ------------------------------------------------ | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `topic`            | string                       | N/A                                              | true      | Topic of the message                                                                                                                                                              |
| `event`            | string                       | N/A                                              | true      | Event name within the topic                                                                                                                                                       |
| `payload`          | `Record<string, unknown>`    | N/A                                              | true      | Plain object payload (arrays, `null`, and primitives are rejected)                                                                                                                |
| `scope`            | `"local"` \| `"distributed"` | `"local"`                                        | false     | Mesh-only on publish input. `"distributed"` sends the message to the gateway when WebSocket is enabled                                                                            |
| `broadcastToPeers` | boolean                      | `false`                                          | false     | When the gateway `peerRebroadcastPolicy` is `"perMessage"` (default), controls whether other connected clients receive a copy. Ignored when the policy is `"always"` or `"never"` |
| `timestamp`        | number                       | `Date.now()`                                     | false     | Moment the message was created                                                                                                                                                    |
| `origin`           | `"mesh"` \| `"gateway"`      | N/A                                              | false     | Autofilled by the library; not set by callers                                                                                                                                     |
| `traceId`          | string                       | from `traceIdFactory` when assignment is enabled | false     | Optional correlation id. Presence depends on `assignMessageTraceId` / an explicit publish `traceId`                                                                               |

Example mesh / wire message:

```javascript
{
  "topic": "catalog",
  "event": "view",
  "payload": { "productId": "sku-1" },
  "scope": "distributed",
  "broadcastToPeers": true,
  "timestamp": 1786568885432,
  "origin": "mesh",
  "traceId": "aa8e9d4a-…"
}
```

Message shapes differ by path:

1. **Mesh / peer rebroadcast / `gateway.publish` to clients:** full `EventMeshMessage`, including `scope` (gateway-originated publishes use `scope: "distributed"`).
2. **Gateway subscribers:** `scope` is omitted; `sourceClientId` is added for messages that arrived from a WebSocket client; `credential` is the server-derived authenticated connection credential (or `null` when authentication is disabled); `traceId` is optional when present.
3. **Broker adapter envelopes:** `scope` is omitted; `bridgeSource` is added; `sourceClientId` / `targetClientId`.

Peer rebroadcast excludes the originating client.

Example broker envelope:

```javascript
{
  "topic": "catalog",
  "event": "view",
  "payload": { "productId": "sku-1" },
  "timestamp": 1786568885432,
  "broadcastToPeers": true,
  "origin": "mesh",
  "sourceClientId": "cc0g1f6c-…",
  "traceId": "bb9f0e5b-…",
  "bridgeSource": "kafka-bridge"
}
```

`bridgeSource` identifies which broker adapter produced the envelope so the same adapter can ignore self-originated inbound messages and avoid loops.

### Publishers and Subscribers

Publish and subscribe are similar on `mesh` and `gateway`, with important differences called out below.

#### Publishers

Both `mesh.publish` and `gateway.publish` receive a single object argument.

Shared publish properties:

| Property  | Type                      | Default Value                                   | Mandatory | Comments                                                                   |
| --------- | ------------------------- | ----------------------------------------------- | --------- | -------------------------------------------------------------------------- |
| `topic`   | string                    | N/A                                             | true      | Cannot contain `#` or `*` when publishing                                  |
| `event`   | string                    | N/A                                             | true      | Cannot contain `*` when publishing (`#` is allowed as a literal character) |
| `payload` | `Record<string, unknown>` | N/A                                             | true      | Plain object only                                                          |
| `traceId` | string                    | assigned when `assignMessageTraceId` is enabled | false     | Explicit value is preserved when assignment is enabled                     |

Mesh-only publish properties:

| Property           | Type                         | Default Value | Mandatory | Comments                                                          |
| ------------------ | ---------------------------- | ------------- | --------- | ----------------------------------------------------------------- |
| `scope`            | `"local"` \| `"distributed"` | `"local"`     | false     | `"distributed"` forwards to the gateway when WebSocket is enabled |
| `broadcastToPeers` | boolean                      | `false`       | false     | Interpreted by the gateway according to `peerRebroadcastPolicy`   |

Gateway-only publish properties:

| Property         | Type   | Default Value | Mandatory | Comments                                                                                                             |
| ---------------- | ------ | ------------- | --------- | -------------------------------------------------------------------------------------------------------------------- |
| `targetClientId` | string | `undefined`   | false     | When set, sends only to that client. If the client is missing or the socket is not open, the publish silently no-ops |

**Important differences:**

- `mesh.publish` always delivers to matching **local mesh subscribers**, and also sends over WebSocket when `scope === "distributed"` and WebSocket is enabled.
- `gateway.publish` sends only to connected **WebSocket clients**. It does **not** invoke gateway subscribers. Gateway subscribers receive client-originated traffic (and adapter-forwarded traffic published back through the gateway pipeline), not `gateway.publish` fan-out.

```javascript
import mesh from "@event-mesh/core/mesh";
import gateway from "@event-mesh/core/gateway";

mesh.publish({
  topic: "catalog",
  event: "view",
  payload: { productId },
  scope: "distributed",
  broadcastToPeers: true,
});

gateway.publish({
  topic: "chat.room",
  event: "messageSent",
  payload: { text: "targeted" },
  targetClientId: connectedClientIds[0],
});
```

**Warning:** when publishing, wildcards are forbidden in topics (`#` and `*`) and `*` is forbidden in events.

##### Gateway replies

Use `gateway.reply(incomingMessage, reply)` inside a gateway subscriber to send a response only to the WebSocket client that sent the incoming message. `reply` uses the same shape as `gateway.publish` (`GatewayPublishInput`) without `targetClientId`; this type is exported as `GatewayReplyInput`.

The gateway assigns `incomingMessage.sourceClientId` from the trusted server-side WebSocket connection. Frontend code must not send a client ID or attempt to choose the reply target. Replies inherit `incomingMessage.traceId` unless `reply.traceId` is explicitly set. If the originating client disconnects before the reply is published, the reply silently no-ops, matching targeted `gateway.publish` behavior.

```javascript
gateway.subscribe("exports", "requested", async (incomingMessage) => {
  const exportJob = await createExport(incomingMessage.payload);

  gateway.reply(incomingMessage, {
    topic: "exports",
    event: "completed",
    payload: {
      requestId: exportJob.requestId,
      status: "completed",
    },
  });
});
```

#### Subscribers

`mesh.subscribe` and `gateway.subscribe` both take `(topic, event, callback)` and return an **unsubscribe** function `() => void`.

- Mesh callbacks are synchronous: `(message) => void`. Errors are logged with `console.error`.
- Gateway callbacks may be sync or async: `(message) => void | Promise<void>`. Errors can be handled via `onSubscriberError`.

Topics use `.` as the word separator. Events are single strings with no official word separator (`.` is literal in event names).

```javascript
import mesh from "@event-mesh/core/mesh";
import gateway from "@event-mesh/core/gateway";

const unsubscribeMesh = mesh.subscribe(
  "orders.created",
  "orderCreated",
  (incomingMessage) => {
    handleIncomingMessageFunction(incomingMessage);
  },
);

const unsubscribeGateway = gateway.subscribe(
  "orders.created",
  "orderCreated",
  (incomingMessage) => {
    handleIncomingMessageFunction(incomingMessage);
  },
);
```

Subscriptions may use wildcards. Topic wildcards follow the AMQP-style pattern: `#` matches zero or more words, and `*` matches exactly one word. Wildcards must be entire topic words (for example `cart.*.edit` is valid; `car*.edit` is not).

##### Topic wildcards (`*`, `#`)

| Subscribe pattern  | Valid? | Matches                                                                            | Does **not** match                                  |
| ------------------ | ------ | ---------------------------------------------------------------------------------- | --------------------------------------------------- |
| `orders.created`   | Yes    | Exact: `orders.created`                                                            | `orders.updated`, `orders.created.v2`               |
| `orders.*`         | Yes    | Exactly one word after `orders`: `orders.created`, `orders.updated`                | `orders` (no word), `orders.us.created` (two words) |
| `orders.*.updated` | Yes    | Exactly one middle word: `orders.ecommerce.updated`                                | `orders.updated`, `orders.a.b.updated`              |
| `orders.#`         | Yes    | Zero or more words after `orders`: `orders`, `orders.created`, `orders.us.created` | `inventory.created`                                 |
| `orders.#.created` | Yes    | Any depth between, ending in `created`: `orders.created`, `orders.us.created`      | `orders.updated`                                    |
| `#`                | Yes    | Any topic at any depth: `orders`, `a.b.c`                                          | —                                                   |
| `car*.edit`        | No     | —                                                                                  | Invalid: `*` must be a whole word                   |
| `car#.edit`        | No     | —                                                                                  | Invalid: `#` must be a whole word                   |
| `orders.*created`  | No     | —                                                                                  | Invalid: embedded `*`                               |

Topic words separated by `.` cannot be empty (leading, trailing, or duplicated dots such as `topic..empty` are invalid).

##### Event wildcards (`*` only)

| Subscribe event | Valid? | Matches                                                | Does **not** match            |
| --------------- | ------ | ------------------------------------------------------ | ----------------------------- |
| `orderCreated`  | Yes    | Exact: `orderCreated`                                  | `orderUpdated`, anything else |
| `*`             | Yes    | Any event on a matching topic                          | —                             |
| `edit*`         | No     | —                                                      | Invalid: `*` must be alone    |
| `*est*`         | No     | —                                                      | Invalid: more than one `*`    |
| `order.*`       | No     | —                                                      | Invalid: `*` must be alone    |
| `order.created` | Yes    | Exact event name `order.created` (`.` is literal here) | Other event names             |

##### Combined subscribe examples

| `subscribe(topic, event)`            | Meaning                                                |
| ------------------------------------ | ------------------------------------------------------ |
| `("orders.created", "orderCreated")` | That topic + that event only                           |
| `("orders.*", "orderCreated")`       | One-level topics under `orders` + event `orderCreated` |
| `("orders.#", "orderCreated")`       | Any depth under `orders` + event `orderCreated`        |
| `("orders.created", "*")`            | Topic `orders.created` + any event                     |
| `("orders.#", "*")`                  | Any topic under `orders` + any event                   |
| `("#", "*")`                         | Everything                                             |

### Configurations

Both `mesh` and `gateway` can be configured before first use. All properties are optional; defaults apply when omitted.

#### Mesh

Mesh accepts the following properties when being configured:

| Properties                                         | Type                                                      | Default Value             | Mandatory | Comments                                                                                                                                            |
| -------------------------------------------------- | --------------------------------------------------------- | ------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `gatewayUrl`                                       | string                                                    | `"ws://localhost"`        | false     | Host URL used with `gatewayPort` as `` `${gatewayUrl}:${gatewayPort}` `` when WebSocket is enabled. Do not include a port in this value             |
| `gatewayPort`                                      | number                                                    | `3002`                    | false     | Gateway port appended to `gatewayUrl` when WebSocket is enabled                                                                                     |
| `enableWebSocket`                                  | boolean                                                   | `true`                    | false     | Enables the mesh WebSocket **client** (global `WebSocket`) used to exchange distributed messages with the gateway. Does not require installing `ws` |
| `reconnectInitialDelayMs`                          | number                                                    | `500`                     | false     | Initial reconnect delay (ms) after a WebSocket disconnection; base for exponential backoff                                                          |
| `reconnectMaxDelayMs`                              | number                                                    | `5000`                    | false     | Maximum reconnect delay (ms) during WebSocket reconnect backoff                                                                                     |
| `pendingMessagesMaxSize`                           | number                                                    | `2000`                    | false     | Max size of the outbound pending-message queue while disconnected (WebSocket only)                                                                  |
| `pendingMessagesOverflowPolicy`                    | `"dropOldest"` \| `"replaceNewest"` \| `"rejectIncoming"` | `"dropOldest"`            | false     | Behavior when the pending-message queue is full                                                                                                     |
| `onPendingMessageDropped`                          | `(droppedMessage: EventMeshMessage) => void`              | `undefined`               | false     | Callback when a pending WebSocket message is dropped due to overflow                                                                                |
| `deliveryMode`                                     | `"synchronous"` \| `"sequential"` \| `"perTopic"`         | `"synchronous"`           | false     | Local subscriber delivery: immediate sync, sequential queue, or per-topic round-robin                                                               |
| `deliverySchedulerConfig`                          | `DeliverySchedulerConfig`                                 | `undefined`               | false     | Extra options for `sequential` / `perTopic` (ignored by `synchronous`)                                                                              |
| `deliverySchedulerConfig.maxIterationsPerTick`     | number                                                    | `500`                     | false     | Max deliveries processed per event-loop tick before yielding                                                                                        |
| `deliverySchedulerConfig.localQueueMaxSize`        | number                                                    | `2000`                    | false     | Max size of the local delivery queue                                                                                                                |
| `deliverySchedulerConfig.localQueueOverflowPolicy` | `"dropOldest"` \| `"replaceNewest"` \| `"rejectIncoming"` | `"dropOldest"`            | false     | Behavior when the local delivery queue is full                                                                                                      |
| `deliverySchedulerConfig.onLocalMessageDropped`    | `(droppedMessage: EventMeshMessage) => void`              | `undefined`               | false     | Callback when a local queued delivery is dropped due to overflow                                                                                    |
| `assignMessageTraceId`                             | boolean                                                   | same as `enableWebSocket` | false     | When `true`, assigns a `traceId` to messages that do not already have one                                                                           |
| `traceIdFactory`                                   | `() => string`                                            | `crypto.randomUUID`       | false     | Factory used to generate `traceId` values when assignment is enabled                                                                                |
| `getConnectionTicket`                               | `() => string \| Promise<string>`                         | `undefined`               | false     | Called before each initial/reconnect WebSocket attempt; a non-empty result is URL-encoded as the `ticket` query parameter                            |

Mesh being configured example:

```javascript
import { configureMesh } from "@event-mesh/core/mesh";

configureMesh({
  gatewayUrl: "ws://localhost",
  gatewayPort: 3002,
  enableWebSocket: true,
  reconnectInitialDelayMs: 500,
  reconnectMaxDelayMs: 5000,
  pendingMessagesMaxSize: 2000,
  pendingMessagesOverflowPolicy: "dropOldest",
  onPendingMessageDropped: (droppedMessage) => {
    console.warn("configureMesh - droppedMessage");
    console.warn(droppedMessage);
  },
  deliveryMode: "perTopic",
  deliverySchedulerConfig: {
    maxIterationsPerTick: 500,
    localQueueMaxSize: 2000,
    localQueueOverflowPolicy: "dropOldest",
    onLocalMessageDropped: (droppedMessage) => {
      console.warn("configureMesh - localDroppedMessage");
      console.warn(droppedMessage);
    },
  },
  assignMessageTraceId: true,
  traceIdFactory: () => crypto.randomUUID(),
});
```

#### Gateway

Gateway accepts the following properties when being configured:

| Properties              | Type                                               | Default Value                | Mandatory | Comments                                                                                                              |
| ----------------------- | -------------------------------------------------- | ---------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------- |
| `gatewayPort`           | number                                             | `3002`                       | false     | Port used by the gateway WebSocket server                                                                             |
| `gatewayUrl`            | string                                             | `undefined`                  | false     | Accepted via the shared base config type, but unused by the vanilla gateway (only the mesh client uses it)            |
| `peerRebroadcastPolicy` | `"never"` \| `"always"` \| `"perMessage"`          | `"perMessage"`               | false     | Controls rebroadcast to other connected clients: never, always, or only when the message has `broadcastToPeers: true` |
| `assignMessageTraceId`  | boolean                                            | `true`                       | false     | When `true`, assigns a `traceId` to messages that do not already have one                                             |
| `traceIdFactory`        | `() => string`                                     | `randomUUID` (`node:crypto`) | false     | Factory used to generate `traceId` values when assignment is enabled                                                  |
| `onClientConnect`       | `(clientId: string) => void`                       | `undefined`                  | false     | Callback when a WebSocket client connects                                                                             |
| `onClientDisconnect`    | `(clientId: string) => void`                       | `undefined`                  | false     | Callback when a WebSocket client disconnects                                                                          |
| `onMessageError`        | `(clientId: string, error: unknown) => void`       | `undefined`                  | false     | Callback when processing an incoming client message fails                                                             |
| `onSubscriberError`     | `(context: GatewaySubscriberErrorContext) => void` | `undefined`                  | false     | Callback when a gateway subscriber throws or rejects                                                                  |
| `authenticateConnection` | `AuthenticateConnection`                           | `undefined`                  | false     | Validates the HTTP upgrade request and returns a credential object to accept the client; a null/invalid/throwing result rejects with HTTP 401       |
| `authorizeMessage`     | `AuthorizeMessage`                                  | `undefined`                  | false     | Runs after inbound message validation and before rebroadcast/subscribers; `false` blocks delivery and reports through `onMessageError`              |

`GatewaySubscriberErrorContext` shape:

```typescript
{
  sourceClientId: string;
  topic: string;
  event: string;
  error: unknown;
}
```

Gateway being configured example:

```javascript
import { configureGateway } from "@event-mesh/core/gateway";
import { randomUUID } from "node:crypto";

configureGateway({
  gatewayPort: 3002,
  peerRebroadcastPolicy: "perMessage",
  assignMessageTraceId: true,
  traceIdFactory: () => randomUUID(),
  onClientConnect: (clientId) => {
    console.log("configureGateway - clientId");
    console.log(clientId);
  },
  onClientDisconnect: (clientId) => {
    console.log("configureGateway - clientId");
    console.log(clientId);
  },
  onMessageError: (clientId, error) => {
    console.error("configureGateway - clientId");
    console.error(clientId);
    console.error("configureGateway - error");
    console.error(error);
  },
  onSubscriberError: (context) => {
    console.error("configureGateway - context");
    console.error(context);
  },
});
```

### Broker Adapters

Broker adapters connect the `gateway` to industry brokers such as Kafka and RabbitMQ. Shared options apply to both adapters; each adapter also has broker-specific options.

#### Shared broker adapter properties

| Properties             | Type                                     | Default Value                                 | Mandatory | Comments                                                                                             |
| ---------------------- | ---------------------------------------- | --------------------------------------------- | --------- | ---------------------------------------------------------------------------------------------------- |
| `bridgeSource`         | string                                   | N/A                                           | true      | Unique adapter id; stamped on outbound envelopes and used to ignore self-originated inbound messages |
| `onError`              | `(context: AdapterErrorContext) => void` | N/A                                           | true      | Callback for adapter errors during `start`, `stop`, `gatewayToBroker`, or `brokerToGateway`          |
| `gatewayConfig`        | `EventMeshGatewayConfig`                 | `undefined`                                   | false     | Used to create a gateway when `gatewayInstance` is not provided                                      |
| `gatewayInstance`      | gateway bridge instance                  | `EventMeshGateway.getInstance(gatewayConfig)` | false     | Existing gateway to attach when lifecycle is managed outside the adapter                             |
| `ownsGatewayLifecycle` | boolean                                  | `true`                                        | false     | When `true`, `start()` / `stop()` also start and stop the gateway                                    |
| `gatewayTopicPattern`  | string                                   | `"#"`                                         | false     | Topic pattern used to capture gateway subscriber traffic forwarded to the broker                     |
| `gatewayEventPattern`  | string                                   | `"*"`                                         | false     | Event pattern used to capture gateway subscriber traffic forwarded to the broker                     |

`AdapterErrorContext` shape:

```typescript
{
  phase: "start" | "stop" | "gatewayToBroker" | "brokerToGateway";
  error: unknown;
}
```

#### RabbitMQ

The RabbitMQ broker adapter forwards messages that reach gateway subscribers to RabbitMQ, and forwards messages consumed from RabbitMQ back into the gateway so mesh clients (and gateway subscribers) can receive them.

Outbound envelopes include `bridgeSource`. Inbound messages with the same `bridgeSource` are ignored to avoid loops.

On connect, the adapter asserts the configured exchange and inbound queue as durable by default, binds the queue with the routing key pattern, and publishes outbound messages as persistent JSON. Outbound routing keys default to `envelope.topic` unless `outboundRoutingKeyFactory` is set. If the connection or channel closes unexpectedly, the adapter attempts to reconnect.

Dead-letter support (`sendDeadMessagesToDLX`) asserts a **direct** dead-letter exchange (hardcoded), a dead-letter queue, and configures the inbound queue with dead-letter arguments.

Import from `@event-mesh/core/gateway/rabbitmq` (peer dependency: `amqplib`).

##### RabbitMQ-specific properties

| Properties                  | Type                                                 | Default Value        | Mandatory | Comments                                                                            |
| --------------------------- | ---------------------------------------------------- | -------------------- | --------- | ----------------------------------------------------------------------------------- |
| `connectionUrl`             | string                                               | N/A                  | true      | AMQP connection URL (for example `"amqp://localhost"`)                              |
| `exchangeName`              | string                                               | N/A                  | true      | Exchange used for outbound publishes and inbound binding                            |
| `inboundQueueName`          | string                                               | N/A                  | true      | Queue consumed for broker-to-gateway traffic                                        |
| `inboundRoutingKeyPattern`  | string                                               | `"#"`                | false     | Routing key used when binding the inbound queue                                     |
| `exchangeType`              | `"topic"` \| `"direct"` \| `"fanout"` \| `"headers"` | `"topic"`            | false     | Exchange type asserted on connect                                                   |
| `prefetchCount`             | number                                               | `100`                | false     | Channel prefetch for inbound consumption                                            |
| `assertExchangeOptions`     | `Options.AssertExchange`                             | `{ durable: true }`  | false     | Extra options merged into `assertExchange`                                          |
| `assertQueueOptions`        | `Options.AssertQueue`                                | `{ durable: true }`  | false     | Extra options merged into `assertQueue`                                             |
| `outboundRoutingKeyFactory` | `(envelope: BrokerMessageEnvelope) => string`        | `envelope.topic`     | false     | Builds the routing key for outbound publishes                                       |
| `requeueOnConsumerError`    | boolean                                              | `false`              | false     | When `true`, nacks and requeues on handler failure; otherwise nacks without requeue |
| `sendDeadMessagesToDLX`     | boolean                                              | falsy                | false     | When `true`, asserts DLX/DLQ topology and configures dead-letter arguments          |
| `deadLetterExchangeName`    | string                                               | `"eventgateway-dlx"` | false     | Dead-letter exchange name when DLX is enabled                                       |
| `deadLetterQueueName`       | string                                               | `"eventgateway-dlq"` | false     | Dead-letter queue name when DLX is enabled                                          |
| `deadLetterRoutingKey`      | string                                               | `"#"`                | false     | Routing key for DLQ bind and `x-dead-letter-routing-key`                            |
| `maxRetries`                | number                                               | `undefined`          | false     | Accepted by the options type, but not used by the adapter implementation            |

##### Usage example

```javascript
import { RabbitMqGatewayAdapter } from "@event-mesh/core/gateway/rabbitmq";

const rabbitAdapter = new RabbitMqGatewayAdapter({
  bridgeSource: "rabbit-bridge",
  connectionUrl: "amqp://localhost",
  exchangeName: "event-mesh",
  inboundQueueName: "event-mesh.gateway.inbound",
  inboundRoutingKeyPattern: "#",
  exchangeType: "topic",
  prefetchCount: 100,
  requeueOnConsumerError: false,
  outboundRoutingKeyFactory: (envelope) =>
    `${envelope.topic}.${envelope.event}`,
  gatewayConfig: {
    gatewayPort: 3002,
    peerRebroadcastPolicy: "perMessage",
    onClientConnect: (clientId) => {
      console.log("rabbitAdapter - clientId");
      console.log(clientId);
    },
    onClientDisconnect: (clientId) => {
      console.log("rabbitAdapter - clientId");
      console.log(clientId);
    },
    onMessageError: (clientId, error) => {
      console.error("rabbitAdapter - clientId");
      console.error(clientId);
      console.error("rabbitAdapter - error");
      console.error(error);
    },
    onSubscriberError: (context) => {
      console.error("rabbitAdapter - context");
      console.error(context);
    },
  },
  onError: ({ phase, error }) => {
    console.error("rabbitAdapter - phase");
    console.error(phase);
    console.error("rabbitAdapter - error");
    console.error(error);
  },
});

await rabbitAdapter.start();

// later
await rabbitAdapter.stop();
```

##### Dead-letter example

```javascript
import { RabbitMqGatewayAdapter } from "@event-mesh/core/gateway/rabbitmq";

const rabbitAdapter = new RabbitMqGatewayAdapter({
  bridgeSource: "rabbit-bridge",
  connectionUrl: "amqp://localhost",
  exchangeName: "event-mesh",
  inboundQueueName: "event-mesh.gateway.inbound",
  sendDeadMessagesToDLX: true,
  deadLetterExchangeName: "eventgateway-dlx",
  deadLetterQueueName: "eventgateway-dlq",
  deadLetterRoutingKey: "#",
  requeueOnConsumerError: false,
  onError: ({ phase, error }) => {
    console.error("rabbitAdapter - phase");
    console.error(phase);
    console.error("rabbitAdapter - error");
    console.error(error);
  },
});

await rabbitAdapter.start();
```

##### Using an existing gateway instance

```javascript
import gateway, { configureGateway } from "@event-mesh/core/gateway";
import { RabbitMqGatewayAdapter } from "@event-mesh/core/gateway/rabbitmq";

configureGateway({
  gatewayPort: 3002,
  peerRebroadcastPolicy: "perMessage",
});

await gateway.start();

const rabbitAdapter = new RabbitMqGatewayAdapter({
  bridgeSource: "rabbit-bridge",
  connectionUrl: "amqp://localhost",
  exchangeName: "event-mesh",
  inboundQueueName: "event-mesh.gateway.inbound",
  gatewayInstance: gateway,
  ownsGatewayLifecycle: false,
  onError: ({ phase, error }) => {
    console.error("rabbitAdapter - phase");
    console.error(phase);
    console.error("rabbitAdapter - error");
    console.error(error);
  },
});

await rabbitAdapter.start();
```

#### Kafka

The Kafka broker adapter forwards messages that reach gateway subscribers to a Kafka topic, and forwards messages consumed from Kafka back into the gateway so mesh clients (and gateway subscribers) can receive them.

Outbound envelopes include `bridgeSource`. Inbound messages with the same `bridgeSource` are ignored to avoid loops.

On `start()`, the adapter connects a KafkaJS producer and consumer. Gateway messages are published to `outboundTopic` as JSON, using `envelope.topic` as the partition key unless `partitionKeyFactory` is provided. The consumer subscribes to `inboundTopic` when set; otherwise it uses `outboundTopic`.

Import from `@event-mesh/core/gateway/kafka` (peer dependency: `kafkajs`). Shared adapter properties are documented above.

##### Kafka-specific properties

| Properties            | Type                                          | Default Value           | Mandatory | Comments                                                                     |
| --------------------- | --------------------------------------------- | ----------------------- | --------- | ---------------------------------------------------------------------------- |
| `kafkaConfig`         | `KafkaConfig`                                 | N/A                     | true      | KafkaJS client configuration (for example `{ brokers: ["localhost:9092"] }`) |
| `consumerGroupId`     | string                                        | N/A                     | true      | Consumer group ID for the KafkaJS consumer                                   |
| `outboundTopic`       | string                                        | N/A                     | true      | Kafka topic used when publishing gateway messages                            |
| `inboundTopic`        | string                                        | same as `outboundTopic` | false     | Kafka topic consumed for broker-to-gateway traffic                           |
| `fromBeginning`       | boolean                                       | `false`                 | false     | Whether the consumer starts from the beginning of the subscribed topic       |
| `partitionKeyFactory` | `(envelope: BrokerMessageEnvelope) => string` | `envelope.topic`        | false     | Builds the Kafka message key for outbound publishes                          |

##### Usage example

```javascript
import { KafkaGatewayAdapter } from "@event-mesh/core/gateway/kafka";

const kafkaAdapter = new KafkaGatewayAdapter({
  bridgeSource: "kafka-bridge",
  kafkaConfig: {
    brokers: ["localhost:9092"],
    clientId: "event-mesh-gateway",
  },
  consumerGroupId: "event-mesh-gateway-group",
  outboundTopic: "event-mesh.gateway.outbound",
  inboundTopic: "event-mesh.gateway.inbound",
  fromBeginning: false,
  partitionKeyFactory: (envelope) => `${envelope.topic}:${envelope.event}`,
  gatewayConfig: {
    gatewayPort: 3002,
    peerRebroadcastPolicy: "perMessage",
    onClientConnect: (clientId) => {
      console.log("kafkaAdapter - clientId");
      console.log(clientId);
    },
    onClientDisconnect: (clientId) => {
      console.log("kafkaAdapter - clientId");
      console.log(clientId);
    },
    onMessageError: (clientId, error) => {
      console.error("kafkaAdapter - clientId");
      console.error(clientId);
      console.error("kafkaAdapter - error");
      console.error(error);
    },
    onSubscriberError: (context) => {
      console.error("kafkaAdapter - context");
      console.error(context);
    },
  },
  onError: ({ phase, error }) => {
    console.error("kafkaAdapter - phase");
    console.error(phase);
    console.error("kafkaAdapter - error");
    console.error(error);
  },
});

await kafkaAdapter.start();

// later
await kafkaAdapter.stop();
```

##### Using a single shared topic

```javascript
import { KafkaGatewayAdapter } from "@event-mesh/core/gateway/kafka";

const kafkaAdapter = new KafkaGatewayAdapter({
  bridgeSource: "kafka-bridge",
  kafkaConfig: {
    brokers: ["localhost:9092"],
  },
  consumerGroupId: "event-mesh-gateway-group",
  outboundTopic: "event-mesh.gateway",
  // inboundTopic omitted on purpose: consumer uses outboundTopic
  fromBeginning: false,
  onError: ({ phase, error }) => {
    console.error("kafkaAdapter - phase");
    console.error(phase);
    console.error("kafkaAdapter - error");
    console.error(error);
  },
});

await kafkaAdapter.start();
```

##### Using an existing gateway instance

```javascript
import gateway, { configureGateway } from "@event-mesh/core/gateway";
import { KafkaGatewayAdapter } from "@event-mesh/core/gateway/kafka";

configureGateway({
  gatewayPort: 3002,
  peerRebroadcastPolicy: "perMessage",
});

await gateway.start();

const kafkaAdapter = new KafkaGatewayAdapter({
  bridgeSource: "kafka-bridge",
  kafkaConfig: {
    brokers: ["localhost:9092"],
  },
  consumerGroupId: "event-mesh-gateway-group",
  outboundTopic: "event-mesh.gateway.outbound",
  inboundTopic: "event-mesh.gateway.inbound",
  gatewayInstance: gateway,
  ownsGatewayLifecycle: false,
  onError: ({ phase, error }) => {
    console.error("kafkaAdapter - phase");
    console.error(phase);
    console.error("kafkaAdapter - error");
    console.error(error);
  },
});

await kafkaAdapter.start();
```
