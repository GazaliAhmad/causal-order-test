import type { RuntimeDedupeConfig, SimulationEvent } from "./deployment-common.js";

export interface HarnessClockAdapter {
  now(): SimulationEvent["clock"];
  receive(clock: SimulationEvent["clock"]): SimulationEvent["clock"];
}

export interface HarnessDedupeAdapter {
  filter(event: SimulationEvent): unknown;
  updateWindow?(seconds: number): void;
  getStats(): Record<string, unknown>;
  destroy(): void;
}

export interface HarnessOrderingOptions {
  batchSize: number;
  maxLateArrivalMs: bigint;
  lateArrivalPolicy: string;
  strict: boolean;
  allowUnknownOrder: boolean;
  detectAnomalies: boolean;
  tieBreaker: string;
}

export interface HarnessOrderingBatch extends Record<string, any> {}

export interface HarnessPipelineProvider {
  createClockAdapter(options: {
    nodeId: string;
    now: () => bigint;
  }): HarnessClockAdapter;
  createDedupeAdapter(options: {
    config: RuntimeDedupeConfig;
    nowProvider: () => bigint;
  }): HarnessDedupeAdapter;
  orderEvents(
    source: AsyncIterable<SimulationEvent>,
    options: HarnessOrderingOptions,
  ): AsyncIterable<HarnessOrderingBatch>;
}

