import defaultPipeline from "@causal-order/testing/providers/default";

const TRACE_SYMBOL = Symbol.for(
  "@causal-order/testing/shutdown-contract-trace",
);

export const harnessPipeline = {
  ...defaultPipeline,
  async createMonitorAdapter(options) {
    const trace = globalThis[TRACE_SYMBOL];
    let lateReplayRecorded = false;
    const monitor = await defaultPipeline.createMonitorAdapter({
      ...options,
      deliverToDedupe(event, context) {
        if (
          trace?.lateId === event.id &&
          context?.replay === true &&
          !lateReplayRecorded
        ) {
          lateReplayRecorded = true;
          trace.record("late_event_delivered_to_dedupe");
        }
        return options.deliverToDedupe(event, context);
      },
    });
    let latePrepared = false;
    return {
      ...monitor,
      async ingest(event, sourceStreamId) {
        if (
          trace?.stopStarted === true &&
          trace?.lateId === event.id &&
          !latePrepared
        ) {
          latePrepared = true;
          await monitor.updateComponentHealth("causal-order", "offline", {
            fixture: "delayed-stop",
          });
          const result = await monitor.ingest(event, sourceStreamId);
          await monitor.updateComponentHealth("causal-order", "online", {
            fixture: "delayed-stop",
          });
          trace.record("late_event_monitor_ingested");
          trace.resolveLateIngested();
          return result;
        }
        return monitor.ingest(event, sourceStreamId);
      },
    };
  },
};

export default harnessPipeline;
