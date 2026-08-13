import { afterEach, describe, expect, it, jest } from "@jest/globals";
import {
  INVALID_DELIVERY_MODE,
  MESH_CONFIGURE_AFTER_INITIALIZATION,
} from "../mesh/constants/mesh.constants.js";

describe("mesh entry module", () => {
  afterEach(async () => {
    try {
      const { EventMesh } = await import("../mesh/EventMesh.js");
      EventMesh.getInstance().close();
    } catch {
      // Mesh module may not have initialized EventMesh in every test.
    }
    jest.resetModules();
  });

  it("exports EventMesh and configureMesh", async () => {
    const meshModule = await import("../mesh.js");

    expect(meshModule.EventMesh).toBeDefined();
    expect(meshModule.configureMesh).toBeDefined();
    expect(meshModule.default).toBeDefined();
  });

  it("applies configureMesh options when the proxy is first used", async () => {
    jest.resetModules();
    const { default: mesh, configureMesh } = await import("../mesh.js");

    configureMesh({ enableWebSocket: false });

    const callback = jest.fn();
    mesh.subscribe("orders.created", "orderCreated", callback);
    mesh.publish({
      topic: "orders.created",
      event: "orderCreated",
      payload: { id: 1 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: "orders.created",
        event: "orderCreated",
        payload: { id: 1 },
      }),
    );
  });

  it("throws when configureMesh is called after the proxy initializes the mesh", async () => {
    jest.resetModules();
    const { default: mesh, configureMesh } = await import("../mesh.js");

    configureMesh({ enableWebSocket: false });
    mesh.subscribe("orders.created", "orderCreated", jest.fn());

    expect(() => configureMesh({ enableWebSocket: false })).toThrow(
      MESH_CONFIGURE_AFTER_INITIALIZATION,
    );
  });

  it("throws when configureMesh receives invalid configuration", async () => {
    jest.resetModules();
    const { configureMesh } = await import("../mesh.js");

    expect(() =>
      configureMesh({ deliveryMode: "invalid" as "synchronous" }),
    ).toThrow(INVALID_DELIVERY_MODE);
  });

  it("binds mesh instance methods so they keep the correct this context", async () => {
    jest.resetModules();
    const { default: mesh, configureMesh } = await import("../mesh.js");

    configureMesh({ enableWebSocket: false });

    const boundSubscribe = mesh.subscribe;
    const boundPublish = mesh.publish;
    const callback = jest.fn();

    boundSubscribe("inventory.updated", "stockChanged", callback);
    boundPublish({
      topic: "inventory.updated",
      event: "stockChanged",
      payload: { qty: 3 },
      scope: "local",
    });

    expect(callback).toHaveBeenCalledTimes(1);
  });

  it("returns non-function property access results from the proxy", async () => {
    jest.resetModules();
    const { default: mesh, configureMesh } = await import("../mesh.js");

    configureMesh({ enableWebSocket: false });

    expect(
      (mesh as unknown as Record<string, unknown>).nonExistentProperty,
    ).toBeUndefined();
  });
});
