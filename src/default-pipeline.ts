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
      filterWithResult: (event) => gate.filterWithResult(event as any),
      updateWindow: (seconds) => gate.updateWindow(seconds),
      getStats: () => gate.getStats() as unknown as Record<string, unknown>,
      destroy: () => gate.destroy(),
    };
  },
  async createMonitorAdapter(options) {
    const runtimeConfig =
      options.runtimeConfig as { monitorConfig?: Record<string, unknown> };
    const specifier =
      typeof runtimeConfig.monitorConfig === "object" &&
      runtimeConfig.monitorConfig !== null &&
      typeof runtimeConfig.monitorConfig.moduleSpecifier === "string"
        ? String(
            runtimeConfig.monitorConfig.moduleSpecifier,
          )
        : "@causal-order/monitor";
    const mod = (await import(specifier)) as Record<string, unknown>;
    const Adapter = mod.TransportMonitorAdapter as
      | (new (
          handlers: Record<string, unknown>,
          config?: Record<string, unknown>,
        ) => any)
      | undefined;

    if (typeof Adapter !== "function") {
      throw new Error(
        `Monitor module ${specifier} must export TransportMonitorAdapter`,
      );
    }

    const monitorConfig =
      typeof runtimeConfig.monitorConfig === "object" &&
      runtimeConfig.monitorConfig !== null
        ? runtimeConfig.monitorConfig
        : {};

    const rawAdapter = new Adapter(
      {
        deliverToDedupe: options.deliverToDedupe,
        deliverToOrder: options.deliverToOrder,
        onBuffered: options.onBuffered,
        onDecision: options.onDecision,
        onReplayStateChange: options.onReplayStateChange,
      },
      {
        now: options.nowProvider,
        reservoir: {
          databasePath:
            typeof monitorConfig.databasePath === "string"
              ? monitorConfig.databasePath
              : ":memory:",
          rollingBufferWindowMs: BigInt(
            (monitorConfig.rollingBufferWindowMs as string | number | bigint | boolean | null | undefined) ??
              4n * 60n * 60n * 1000n,
          ),
          fullOutageMaxWindowMs: BigInt(
            (monitorConfig.fullOutageMaxWindowMs as string | number | bigint | boolean | null | undefined) ??
              6n * 60n * 60n * 1000n,
          ),
          pruneIntervalMs: BigInt(
            (monitorConfig.pruneIntervalMs as string | number | bigint | boolean | null | undefined) ??
              60_000n,
          ),
        },
      },
    );

    return {
      ingest: (event, sourceStreamId) => rawAdapter.ingest(event, sourceStreamId),
      updateComponentHealth: (component, state, details) =>
        rawAdapter.updateComponentHealth(component, {
          state,
          details,
        }),
      observeHeartbeat: (component, observedAt, details) =>
        rawAdapter.observeHeartbeat(component, observedAt, details),
      getSnapshot: () => rawAdapter.getSnapshot() as Record<string, unknown>,
      getReplaySnapshot: () =>
        rawAdapter.getReplaySnapshot() as Record<string, unknown>,
      getOperatorSnapshot: () =>
        rawAdapter.getOperatorSnapshot() as Record<string, unknown>,
      getCapacitySnapshot: () =>
        rawAdapter.capacity.getSnapshot() as Record<string, unknown>,
      getLifecycleSnapshot: () =>
        rawAdapter.lifecycle.getSnapshot() as Record<string, unknown>,
      flushLifecycle: (timeoutMs) =>
        rawAdapter.lifecycle.flush(timeoutMs) as Promise<Record<string, unknown>>,
      reconcileRecovery: (limit) => rawAdapter.reconcileRecovery(limit),
      close: () => rawAdapter.close(),
    };
  },
  orderEvents(source, options) {
    return orderEventStream(source as any, options as any) as AsyncIterable<any>;
  },
};

export default harnessPipeline;
