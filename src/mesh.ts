import { MESH_CONFIGURE_AFTER_INITIALIZATION } from "./mesh/constants/mesh.constants.js";
import { EventMesh } from "./mesh/EventMesh.js";
import type {
  EventMeshCallback,
  EventMeshConfig,
  MeshPublishInput,
  WhenConnectedOptions,
} from "./mesh/typings/meshTypes.js";
import { validateEventMeshConfigs } from "./mesh/utils/mesh.validations.js";
import type {
  EventMeshMessage,
  EventMeshPayload,
  EventMeshScope,
  MessageOrigin,
} from "./typing/types.js";

let meshOptions: EventMeshConfig | undefined;
let initialized = false;

function resetMeshModuleState(): void {
  initialized = false;
}

EventMesh.setOnInstanceDestroyed(resetMeshModuleState);

function getMesh(): EventMesh {
  initialized = true;
  return EventMesh.getInstance(meshOptions);
}

function configureMesh(options: EventMeshConfig): void {
  if (initialized) {
    throw new Error(MESH_CONFIGURE_AFTER_INITIALIZATION);
  }
  const hasValidConfigs = validateEventMeshConfigs(options);
  if (!hasValidConfigs.isValid) throw new Error(hasValidConfigs.errorMessage);
  meshOptions = options;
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
  MeshPublishInput,
  MessageOrigin,
  WhenConnectedOptions,
};
export default mesh;
export { EventMesh, configureMesh };
