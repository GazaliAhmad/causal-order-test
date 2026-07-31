export async function createHarnessAdapter({ nodeIds }) {
  const eventHandlers = new Set();
  const peerStateHandlers = new Set();
  const errorHandlers = new Set();
  const disconnectedNodes = new Set();
  const queuedByNode = new Map();
  let started = false;

  const deliver = (event) => {
    queueMicrotask(() => {
      for (const handler of eventHandlers) {
        handler(event, {
          peerId: event.nodeId,
          connectionId: `fixture-${event.nodeId}`,
          receivedAtMs: BigInt(Date.now()),
        });
      }
    });
  };

  return {
    async start() {
      started = true;
      for (const nodeId of nodeIds) emitPeerState(nodeId, "connected");
    },
    async stop() {
      started = false;
      for (const entries of queuedByNode.values()) {
        for (const entry of entries) {
          entry.reject(new Error("scenario fixture stopped before reconnect"));
        }
      }
      queuedByNode.clear();
      for (const nodeId of nodeIds) emitPeerState(nodeId, "disconnected");
    },
    async send(event) {
      if (!started) throw new Error("scenario fixture is not started");
      if (!disconnectedNodes.has(event.nodeId)) {
        deliver(event);
        return;
      }
      return new Promise((resolve, reject) => {
        const entries = queuedByNode.get(event.nodeId) ?? [];
        entries.push({ event, resolve, reject });
        queuedByNode.set(event.nodeId, entries);
      });
    },
    async setNodeConnectivity(nodeId, state) {
      if (state === "disconnected") {
        if (!disconnectedNodes.has(nodeId)) {
          disconnectedNodes.add(nodeId);
          emitPeerState(nodeId, "disconnected");
        }
        return;
      }
      if (!disconnectedNodes.delete(nodeId)) return;
      emitPeerState(nodeId, "connected");
      const entries = queuedByNode.get(nodeId) ?? [];
      queuedByNode.delete(nodeId);
      for (const entry of entries) {
        deliver(entry.event);
        entry.resolve();
      }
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

  function emitPeerState(nodeId, status) {
    for (const handler of peerStateHandlers) {
      handler({
        peerId: nodeId,
        connectionId: `fixture-${nodeId}`,
        status,
        detail: "scenario fixture connectivity control",
      });
    }
  }
}

export default createHarnessAdapter;
