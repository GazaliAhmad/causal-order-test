export async function createHarnessAdapter() {
  const mode = process.env.CAUSAL_ORDER_TESTING_FAULT_MODE ?? "none";
  const eventHandlers = new Set();
  const peerStateHandlers = new Set();
  const errorHandlers = new Set();

  return {
    async start() {
      if (mode === "start-reject") {
        throw new Error("intentional adapter start rejection");
      }
      for (const handler of peerStateHandlers) {
        handler({ peerId: "fixture", status: "connected" });
      }
      if (mode === "sigint") {
        setTimeout(() => process.emit("SIGINT"), 25);
      }
    },
    stop() {
      if (mode === "stop-reject") {
        return Promise.reject(new Error("intentional adapter stop rejection"));
      }
      if (mode === "stop-timeout") {
        return new Promise(() => {});
      }
      if (mode === "sigterm-terminal-recovery") {
        globalThis.__causalOrderTestingTransportStopped = true;
      }
      return Promise.resolve();
    },
    async send(event) {
      if (mode === "send-reject") {
        throw new Error("intentional adapter send rejection");
      }
      for (const handler of eventHandlers) {
        handler(event, { peerId: "fixture" });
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
}

export default createHarnessAdapter;
