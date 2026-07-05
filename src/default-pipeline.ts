import { createHlcClock, orderEventStream } from "causal-order";
import { DedupeGateway } from "@causal-order/dedupe";

import type { HarnessPipelineProvider } from "./pipeline-types.js";

export const harnessPipeline: HarnessPipelineProvider = {
  createClockAdapter({ nodeId, now }) {
    const clock = createHlcClock({ nodeId, now });
    return {
      now: () => clock.now() as any,
      receive: (remoteClock) => clock.receive(remoteClock as any) as any,
    };
  },
  createDedupeAdapter({ config, nowProvider }) {
    const gate = new DedupeGateway({
      ...config,
      nowProvider,
    } as any);
    return {
      filter: (event) => gate.filter(event as any),
      updateWindow: (seconds) => gate.updateWindow(seconds),
      getStats: () => gate.getStats() as unknown as Record<string, unknown>,
      destroy: () => gate.destroy(),
    };
  },
  orderEvents(source, options) {
    return orderEventStream(source as any, options as any) as AsyncIterable<any>;
  },
};

export default harnessPipeline;
