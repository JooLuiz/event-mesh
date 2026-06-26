# Event Mesh

Singleton pub/sub for in-process and WebSocket-distributed events.

Event Mesh is an npm package that decouples frontend modules and components through a shared event bus. It supports local delivery within the same runtime and optional distribution to other clients via a WebSocket gateway. It works well with micro-frontend architectures but can be used in any JavaScript/TypeScript application.

## Features

- Singleton instance (default export with lazy initialization)
- Topic/event pub/sub with wildcard subscriptions
- `local` vs `distributed` scopes
- Optional WebSocket bridge (`enableWebSocket`)
- Exponential backoff reconnect
- TypeScript types exported

## Installation

Install the package with npm or yarn:

```bash
npm install event-mesh
```

```bash
yarn add event-mesh
```

For local development, you can link the package with `npm link`.

## Quick start

Call `configure()` before the first use of the mesh (typically in your app entry point, not inside a component).

```typescript
import eventmesh, { configure } from "event-mesh";

configure({ gatewayUrl: "ws://localhost", gatewayPort: 3002 });

const unsubscribe = eventmesh.subscribe("cart:123", "updated", (message) => {
  console.log(message.payload);
});

eventmesh.publish("cart:123", "updated", { total: 5 });

unsubscribe();
```

If you omit `configure()`, defaults are applied on the first call to `publish`, `subscribe`, or `close`.

## Configuration

Use `configure(options)` to set connection and behavior options before the mesh is initialized.

| Option                    | Type      | Default            | Description                                                                       |
| ------------------------- | --------- | ------------------ | --------------------------------------------------------------------------------- |
| `gatewayUrl`              | `string`  | `"ws://localhost"` | WebSocket host                                                                    |
| `gatewayPort`             | `number`  | `3002`             | WebSocket port                                                                    |
| `reconnectInitialDelayMs` | `number`  | `500`              | Initial reconnect delay (ms)                                                      |
| `reconnectMaxDelayMs`     | `number`  | `5000`             | Maximum reconnect delay (ms)                                                      |
| `enableWebSocket`         | `boolean` | `true`             | When `false`, no WebSocket is opened; `distributed` publish stays in-process only |

### Initialization rules

- `configure()` must run **before** the first call to `publish`, `subscribe`, or `close`.
- Calling `configure()` after the mesh has been initialized throws: `"EventMesh already initialized. Call configure() before the first use."`
- When `enableWebSocket` is `true` (default), the WebSocket connection is established when the mesh is first initialized.

## API reference

### Default export (`eventmesh`)

The default export is a lazy singleton. The instance is created on the first method call.

| Method      | Signature                                 | Notes                                             |
| ----------- | ----------------------------------------- | ------------------------------------------------- |
| `publish`   | `(topic, event, payload, scope?) => void` | `scope` defaults to `"local"`                     |
| `subscribe` | `(topic, event, callback) => () => void`  | Returns an unsubscribe function                   |
| `close`     | `() => void`                              | Closes the WebSocket and stops reconnect attempts |

### Named exports

- `configure(options: EventMeshConfig): void` — set options before first use
- `EventMesh` — class with `getInstance(options?)` for advanced or direct usage

### Exported types

- `EventMeshConfig`
- `EventMeshScope`
- `EventMeshPayload`
- `EventMeshMessage`
- `EventMeshCallback`

```typescript
import eventmesh, {
  configure,
  EventMesh,
  type EventMeshMessage,
  type EventMeshCallback,
} from "event-mesh";
```

## Message model

Subscribers receive an `EventMeshMessage` object:

```typescript
{
  scope: "local" | "distributed";
  topic: string;
  event: string;
  payload: Record<string, unknown>;
}
```

The `payload` must be a plain object (not `null`, not an array).

## Topics and wildcards

### Topic format

Topics use the form `prefix:id` with at most one colon, for example `cart:123`.

### Publish rules

- Wildcards (`*`) are **not** allowed in topic or event when publishing.
- Invalid patterns throw an error with a descriptive message.

### Subscribe rules

- Wildcards are allowed as whole segments only: `cart:*`, `*:123`, `*:*`.
- Event wildcard `"*"` matches all events for the subscribed topic pattern.
- Substring wildcards are **_invalid_**: `produc*:123`, `edit*`.

| Subscription              | Matches                  |
| ------------------------- | ------------------------ |
| `("cart:123", "updated")` | Exact topic and event    |
| `("cart:123", "*")`       | All events on `cart:123` |
| `("cart:*", "updated")`   | `updated` on any cart id |
| `("cart:*", "*")`         | All events on any cart   |
| `("*:*", "deleted")`      | `deleted` on any topic   |

Example:

```typescript
eventmesh.subscribe("cart:123", "updated", (message) => {
  render(message.payload);
});

eventmesh.subscribe("cart:123", "*", (message) => {
  render(message.payload);
});

eventmesh.subscribe("cart:*", "updated", (message) => {
  render(message.payload);
});

eventmesh.subscribe("cart:*", "*", (message) => {
  render(message.payload);
});

eventmesh.subscribe("*:*", "deleted", (message) => {
  render(message.payload);
});
```

## Scopes: `local` vs `distributed`

Every `publish` call always delivers to local subscribers first. The `scope` controls whether the message is also sent over the WebSocket bridge.

- **`local` (default):** in-process delivery only.
- **`distributed`:** in-process delivery **and** sent over WebSocket when `enableWebSocket` is `true`.
- **`distributed` with `enableWebSocket: false`:** in-process delivery only; nothing is sent over the network (no error is thrown).

```typescript
// Local only (default)
eventmesh.publish("cart:123", "updated", { total: 5 });

// Local + WebSocket (when enableWebSocket is true)
eventmesh.publish("cart:123", "updated", { total: 5 }, "distributed");
```

When `enableWebSocket` is `true`, the WebSocket connection is opened during initialization so the mesh can receive remote events as soon as components subscribe.

## React usage

Call `configure()` in your entry file **before** `createRoot().render()`, not inside `useEffect`.

```typescript
// main.tsx
import { configure } from "event-mesh";
import { createRoot } from "react-dom/client";
import App from "./App";

configure({ gatewayUrl: "ws://localhost", gatewayPort: 3002 });

createRoot(document.getElementById("root")!).render(<App />);
```

Subscribe inside `useEffect` and return the unsubscribe function for cleanup:

```typescript
import { useEffect } from "react";
import eventmesh from "event-mesh";

function CartWidget() {
  useEffect(() => {
    return eventmesh.subscribe("cart:*", "updated", (message) => {
      console.log(message.payload);
    });
  }, []);

  return <div>Cart</div>;
}
```

Returning the unsubscribe function prevents duplicate callbacks when React Strict Mode remounts components in development.

## Advanced usage

If you prefer explicit control over the singleton, use `EventMesh.getInstance()` directly:

```typescript
import { EventMesh } from "event-mesh";

const mesh = EventMesh.getInstance({
  gatewayUrl: "ws://localhost",
  gatewayPort: 3002,
  enableWebSocket: false,
});

mesh.publish("cart:123", "updated", { total: 5 });
```

Note: when using the default export, `configure()` must be used before first use. When using `EventMesh.getInstance()` directly, pass options to `getInstance()` instead.

## Development

```bash
npm run build
npm run dev   # watch mode
```

## License

MIT
