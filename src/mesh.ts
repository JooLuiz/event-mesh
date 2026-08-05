import { EventMesh } from "./mesh/EventMesh.js";
import type {
  EventMeshCallback,
  EventMeshConfig,
  PublishOptions,
} from "./mesh/typings/meshTypes.js";
import type {
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
  MessageOrigin,
} from "./typing/types.js";
import { MESH_CONFIGURE_AFTER_INITIALIZATION } from "./utils/constants.js";
import { validateEventMeshConfigs } from "./utils/validations.js";

let meshOptions: EventMeshConfig | undefined;
let initialized = false;

function configureMesh(options: EventMeshConfig): void {
  if (initialized) {
    throw new Error(MESH_CONFIGURE_AFTER_INITIALIZATION);
  }
  const hasValidConfigs = validateEventMeshConfigs(options);
  if (!hasValidConfigs.isValid) throw new Error(hasValidConfigs.errorMessage);
  meshOptions = options;
}

function getMesh(): EventMesh {
  initialized = true;
  return EventMesh.getInstance(meshOptions);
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
  PublishOptions,
  MessageOrigin,
};
export default mesh;
export { EventMesh, configureMesh };
