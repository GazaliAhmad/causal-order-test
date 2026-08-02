import type { RuntimeMonitorConfig } from "./deployment-common.js";
import type { HarnessMonitorAdapter } from "./pipeline-types.js";
import {
  monitorScenarioIncludesTransport,
  resolveMonitorScenario,
} from "./monitor-scenarios.js";

export const DEFAULT_REPLAY_RETENTION_MARGIN_MS = 180_000n;

export function deriveReplayRetentionRequirement(options: {
  durationMs: bigint;
  steadyForMs: bigint;
  replayMarginMs?: bigint;
}): {
  outageDurationMs: bigint;
  replayMarginMs: bigint;
  requiredRetentionMs: bigint;
} {
  const window = deriveOutageWindow(options.durationMs, options.steadyForMs);
  const outageDurationMs = window.endOffsetMs - window.startOffsetMs;
  const replayMarginMs =
    options.replayMarginMs ?? DEFAULT_REPLAY_RETENTION_MARGIN_MS;
  if (replayMarginMs < 0n) {
    throw new Error("replayMarginMs must be non-negative");
  }
  return {
    outageDurationMs,
    replayMarginMs,
    requiredRetentionMs: outageDurationMs + replayMarginMs,
  };
}

type ControlledMonitorComponent = "transport" | "dedupe" | "causal-order";
type ControlledMonitorState = "online" | "offline";

export interface MonitorScenarioSnapshot {
  label: string;
  transport: ControlledMonitorState;
  dedupe: ControlledMonitorState;
  causalOrder: ControlledMonitorState;
}

export interface MonitorOutageController {
  tick(options?: { reconcile?: boolean }): Promise<MonitorScenarioSnapshot | null>;
}

export function createMonitorOutageController(options: {
  elapsedMs: () => bigint;
  monitorAdapter: HarnessMonitorAdapter | null;
  monitorConfig: RuntimeMonitorConfig;
  durationMs: bigint;
  steadyForMs: bigint;
  now: () => bigint;
  setTransportState?: (state: ControlledMonitorState) => Promise<void>;
  onTransition?: (
    component: ControlledMonitorComponent,
    state: ControlledMonitorState,
    snapshot: MonitorScenarioSnapshot,
    elapsedMs: bigint,
  ) => void;
}): MonitorOutageController | null {
  if (!options.monitorAdapter || !options.monitorConfig.enabled) {
    return null;
  }

  const scenario = resolveMonitorScenario(options.monitorConfig.scenarioId);
  if (!scenario || scenario.kind === "healthy") {
    return null;
  }

  const scenarioId = scenario.id;
  if (monitorScenarioIncludesTransport(scenario) && !options.setTransportState) {
    throw new Error(
      `${scenarioId} requires an adapter that implements published transport fault control`,
    );
  }

  const lastState: Partial<Record<ControlledMonitorComponent, ControlledMonitorState>> =
    {};

  return {
    async tick(tickOptions = {}): Promise<MonitorScenarioSnapshot | null> {
      const elapsedMs = options.elapsedMs();
      const snapshot = resolveMonitorScenarioSnapshot({
        scenarioId,
        elapsedMs,
        durationMs: options.durationMs,
        steadyForMs: options.steadyForMs,
      });

      if (lastState.transport !== snapshot.transport) {
        await options.setTransportState?.(snapshot.transport);
        options.onTransition?.(
          "transport",
          snapshot.transport,
          snapshot,
          elapsedMs,
        );
        lastState.transport = snapshot.transport;
      }

      for (const component of ["dedupe", "causal-order"] as const) {
        const desiredState =
          component === "dedupe" ? snapshot.dedupe : snapshot.causalOrder;

        if (lastState[component] !== desiredState) {
          await options.monitorAdapter?.updateComponentHealth(
            component,
            desiredState,
            {
              scenarioId,
              scenarioLabel: snapshot.label,
              elapsedMs: elapsedMs.toString(),
            },
          );
          options.onTransition?.(component, desiredState, snapshot, elapsedMs);
          lastState[component] = desiredState;
        }

        if (desiredState === "online") {
          await options.monitorAdapter?.observeHeartbeat(component, options.now(), {
            scenarioId,
            scenarioLabel: snapshot.label,
            elapsedMs: elapsedMs.toString(),
          });
        }
      }

      if (
        snapshot.dedupe === "online" &&
        snapshot.causalOrder === "online" &&
        tickOptions.reconcile !== false &&
        typeof options.monitorAdapter.reconcileRecovery === "function"
      ) {
        await options.monitorAdapter.reconcileRecovery(
          options.monitorConfig.replayBatchSize,
        );
      }

      return snapshot;
    },
  };
}

function resolveMonitorScenarioSnapshot(input: {
  scenarioId: string;
  elapsedMs: bigint;
  durationMs: bigint;
  steadyForMs: bigint;
}): MonitorScenarioSnapshot {
  const window = deriveOutageWindow(input.durationMs, input.steadyForMs);
  const inOutage =
    input.elapsedMs >= window.startOffsetMs && input.elapsedMs < window.endOffsetMs;

  const scenario = resolveMonitorScenario(input.scenarioId);
  if (!scenario) {
    throw new Error("A monitor scenario is required for outage injection");
  }

  switch (scenario.kind) {
    case "healthy":
      return {
        label: scenario.kind,
        transport: "online",
        dedupe: "online",
        causalOrder: "online",
      };
    case "transport_outage":
      return {
        label: inOutage ? "transport_outage" : "healthy_or_recovery",
        transport: inOutage ? "offline" : "online",
        dedupe: "online",
        causalOrder: "online",
      };
    case "dedupe_bypass":
      return {
        label: inOutage ? "dedupe_outage" : "healthy_or_recovery",
        transport: "online",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: "online",
      };
    case "order_outage":
    case "replay_retry":
      return {
        label: inOutage ? "order_outage" : "healthy_or_recovery",
        transport: "online",
        dedupe: "online",
        causalOrder: inOutage ? "offline" : "online",
      };
    case "dual_outage":
      return {
        label: inOutage ? "dual_outage" : "healthy_or_recovery",
        transport: "online",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: inOutage ? "offline" : "online",
      };
    case "transport_dedupe_outage":
      return {
        label: inOutage ? "transport_dedupe_outage" : "healthy_or_recovery",
        transport: inOutage ? "offline" : "online",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: "online",
      };
    case "transport_order_outage":
      return {
        label: inOutage ? "transport_order_outage" : "healthy_or_recovery",
        transport: inOutage ? "offline" : "online",
        dedupe: "online",
        causalOrder: inOutage ? "offline" : "online",
      };
    case "transport_dedupe_order_outage":
      return {
        label: inOutage
          ? "transport_dedupe_order_outage"
          : "healthy_or_recovery",
        transport: inOutage ? "offline" : "online",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: inOutage ? "offline" : "online",
      };
  }
}

export function deriveOutageWindow(
  durationMs: bigint,
  steadyForMs: bigint,
): {
  startOffsetMs: bigint;
  endOffsetMs: bigint;
} {
  const total = durationMs > 0n ? durationMs : 1n;
  const minLead = 60_000n;
  const maxStart = total > 180_000n ? total / 3n : minLead;
  const startOffsetMs = clampBigInt(steadyForMs + 120_000n, minLead, maxStart);
  const desiredLength = clampBigInt(total / 5n, 120_000n, 720_000n);
  const latestEnd = total > 120_000n ? total - 60_000n : total;
  const endOffsetMs = clampBigInt(
    startOffsetMs + desiredLength,
    startOffsetMs + 30_000n,
    latestEnd,
  );

  return {
    startOffsetMs,
    endOffsetMs,
  };
}

function clampBigInt(value: bigint, min: bigint, max: bigint): bigint {
  if (value < min) {
    return min;
  }
  if (value > max) {
    return max;
  }
  return value;
}
