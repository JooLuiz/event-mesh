import { EventMesh } from "./EventMesh.js";
import {
  EventMeshCallback,
  EventMeshConfig,
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
} from "./typings/types.js";
import { EVENT_MESH_ALREADY_STARTED } from "./utils/constants.js";

let pendingOptions: EventMeshConfig | undefined;
let initialized = false;

function configure(options: EventMeshConfig): void {
  if (initialized) {
    throw new Error(EVENT_MESH_ALREADY_STARTED);
  }
  pendingOptions = options;
}

function getMesh(): EventMesh {
  initialized = true;
  return EventMesh.getInstance(pendingOptions);
}

const mesh = new Proxy({} as EventMesh, {
  get(_target, prop: keyof EventMesh) {
    const instance = getMesh();
    const value = instance[prop];
    if (typeof value === "function") {
      return value.bind(instance);
    }
    return value;
  },
});

export type {
  EventMeshConfig,
  EventMeshScope,
  EventMeshPayload,
  EventMeshMessage,
  EventMeshCallback,
};
export default mesh;
export { EventMesh, configure };
