import { EventMesh } from "./mesh/EventMesh.js";
import type {
  EventMeshCallback,
  EventMeshConfig,
} from "./mesh/typings/meshTypes.js";
import type {
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
} from "./typing/types.js";
import { MESH_CONFIGURE_AFTER_INITIALIZATION } from "./utils/constants.js";

let meshOptions: EventMeshConfig | undefined;
let initialized = false;
let cachedInstance: EventMesh | null = null;

function configureMesh(options: EventMeshConfig): void {
  if (initialized) {
    throw new Error(MESH_CONFIGURE_AFTER_INITIALIZATION);
  }
  meshOptions = options;
}

function getMesh(): EventMesh {
  initialized = true;
  cachedInstance ??= EventMesh.getInstance(meshOptions);
  return cachedInstance;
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
export { EventMesh, configureMesh };
