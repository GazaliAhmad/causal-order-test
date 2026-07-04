import type { HarnessAdapter, HarnessAdapterFactory } from "./adapter-types.js";
import type { SimulationEvent } from "./deployment-common.js";

function cloneEvent(event: SimulationEvent): SimulationEvent {
  return {
    ...event,
    clock: { ...event.clock },
    payload: { ...event.payload },
    dependencyEventIds: event.dependencyEventIds
      ? [...event.dependencyEventIds]
      : undefined,
  };
}

export const createHarnessAdapter: HarnessAdapterFactory = async ({ nodeIds }) => {
  const eventHandlers = new Set<HarnessAdapter["onEvent"] extends (handler: infer T) => () => void ? T : never>();
  const peerStateHandlers = new Set<HarnessAdapter["onPeerState"] extends (handler: infer T) => () => void ? T : never>();
  const errorHandlers = new Set<HarnessAdapter["onError"] extends (handler: infer T) => () => void ? T : never>();

  return {
    async start(): Promise<void> {
      for (const nodeId of nodeIds) {
        for (const handler of peerStateHandlers) {
          handler({
            peerId: nodeId,
            connectionId: `${nodeId}-loopback`,
            status: "connected",
          });
        }
      }
    },

    async stop(): Promise<void> {
      for (const nodeId of nodeIds) {
        for (const handler of peerStateHandlers) {
          handler({
            peerId: nodeId,
            connectionId: `${nodeId}-loopback`,
            status: "disconnected",
          });
        }
      }
    },

    async send(event: SimulationEvent): Promise<void> {
      queueMicrotask(() => {
        const delivered = cloneEvent(event);
        for (const handler of eventHandlers) {
          handler(delivered, {
            peerId: event.nodeId,
            connectionId: `${event.nodeId}-loopback`,
          });
        }
      });
    },

    onEvent(handler) {
      eventHandlers.add(handler);
      return () => eventHandlers.delete(handler);
    },

    onPeerState(handler) {
      peerStateHandlers.add(handler);
      return () => peerStateHandlers.delete(handler);
    },

    onError(handler) {
      errorHandlers.add(handler);
      return () => errorHandlers.delete(handler);
    },
  };
};

export default createHarnessAdapter;
