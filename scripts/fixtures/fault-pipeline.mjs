import defaultPipeline from "../../.build/src/default-pipeline.js";

const mode = process.env.CAUSAL_ORDER_TESTING_FAULT_MODE ?? "none";

export const harnessPipeline = {
  ...defaultPipeline,
  async createMonitorAdapter(options) {
    const monitor = await defaultPipeline.createMonitorAdapter(options);
    if (mode === "monitor-ingest-reject") {
      return {
        ...monitor,
        ingest() {
          return Promise.reject(new Error("intentional monitor ingest rejection"));
        },
      };
    }
    if (mode === "sigterm-terminal-recovery") {
      let emitted = false;
      return {
        ...monitor,
        getOperatorSnapshot() {
          const snapshot = monitor.getOperatorSnapshot();
          if (
            globalThis.__causalOrderTestingTransportStopped === true &&
            !emitted
          ) {
            return {
              ...snapshot,
              replay: {
                ...snapshot.replay,
                gateClosed: true,
              },
            };
          }
          return snapshot;
        },
        async reconcileRecovery(limit) {
          if (
            globalThis.__causalOrderTestingTransportStopped === true &&
            !emitted
          ) {
            emitted = true;
            process.emit("SIGTERM");
          }
          return monitor.reconcileRecovery(limit);
        },
      };
    }
    return monitor;
  },
  orderEvents(source, options) {
    if (mode !== "ordering-reject") {
      return defaultPipeline.orderEvents(source, options);
    }
    return (async function* rejectOrdering() {
      for await (const _event of source) {
        throw new Error("intentional ordering stream rejection");
      }
    })();
  },
};

export default harnessPipeline;
