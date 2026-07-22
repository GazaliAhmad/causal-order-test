import { appendFileSync } from "node:fs";
import { join } from "node:path";

const TRACE_SYMBOL = Symbol.for(
  "@causal-order/testing/shutdown-contract-trace",
);

export async function createHarnessAdapter({ runDir }) {
  const mode = process.env.CAUSAL_ORDER_TESTING_SHUTDOWN_CASE ?? "late-unique";
  const eventHandlers = new Set();
  const peerStateHandlers = new Set();
  const errorHandlers = new Set();
  const heldLateTransmissions = [];
  let firstEvent = null;
  let lateId = null;
  let sequence = 0;
  let resolveLateIngested;
  const lateIngested = new Promise((resolve) => {
    resolveLateIngested = resolve;
  });
  const tracePath = join(runDir, "shutdown-contract-sequence.ndjson");
  const trace = {
    lateId: null,
    stopStarted: false,
    record(kind) {
      sequence += 1;
      appendFileSync(tracePath, `${JSON.stringify({ sequence, kind })}\n`, "utf8");
    },
    resolveLateIngested() {
      resolveLateIngested();
    },
  };
  globalThis[TRACE_SYMBOL] = trace;

  const deliver = (event) => {
    for (const handler of eventHandlers) {
      handler(cloneEvent(event), {
        peerId: event.nodeId,
        connectionId: `${event.nodeId}-delayed-stop`,
      });
    }
  };

  return {
    async start() {},
    async stop() {
      trace.stopStarted = true;
      if (mode === "late-unique") {
        if (heldLateTransmissions.length === 0) {
          throw new Error("Delayed-stop fixture did not retain a late event");
        }
        trace.record("late_event_callback");
        for (const event of heldLateTransmissions) {
          deliver(event);
        }
        await lateIngested;
        return;
      }
      if (mode === "post-stop-callback") {
        setImmediate(() => {
          trace.record("callback_after_stop_resolved");
          if (firstEvent) {
            deliver(firstEvent);
          }
        });
      }
    },
    async send(event) {
      firstEvent ??= cloneEvent(event);
      if (mode === "late-unique") {
        lateId ??= event.id;
        trace.lateId = lateId;
        if (event.id === lateId) {
          heldLateTransmissions.push(cloneEvent(event));
          return;
        }
      }
      queueMicrotask(() => deliver(event));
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

function cloneEvent(event) {
  return {
    ...event,
    clock: { ...event.clock },
    payload: { ...event.payload },
    dependencyEventIds: event.dependencyEventIds
      ? [...event.dependencyEventIds]
      : undefined,
  };
}

export default createHarnessAdapter;
