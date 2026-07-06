import type { RuntimeMonitorConfig } from "./deployment-common.js";
import type { HarnessMonitorAdapter } from "./pipeline-types.js";

type ControlledMonitorComponent = "dedupe" | "causal-order";
type ControlledMonitorState = "online" | "offline";

export interface MonitorScenarioSnapshot {
  label: string;
  dedupe: ControlledMonitorState;
  causalOrder: ControlledMonitorState;
}

export interface MonitorOutageController {
  tick(): Promise<MonitorScenarioSnapshot | null>;
}

export function createMonitorOutageController(options: {
  elapsedMs: () => bigint;
  monitorAdapter: HarnessMonitorAdapter | null;
  monitorConfig: RuntimeMonitorConfig;
  durationMs: bigint;
  steadyForMs: bigint;
  now: () => bigint;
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

  const scenarioId = options.monitorConfig.scenarioId;
  if (!scenarioId) {
    return null;
  }

  const lastState: Partial<Record<ControlledMonitorComponent, ControlledMonitorState>> =
    {};

  return {
    async tick(): Promise<MonitorScenarioSnapshot | null> {
      const elapsedMs = options.elapsedMs();
      const snapshot = resolveMonitorScenarioSnapshot({
        scenarioId,
        elapsedMs,
        durationMs: options.durationMs,
        steadyForMs: options.steadyForMs,
      });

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

  switch (input.scenarioId) {
    case "monitor-dedupe-outage":
      return {
        label: inOutage ? "dedupe_outage" : "healthy_or_recovery",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: "online",
      };
    case "monitor-order-outage":
    case "monitor-replay-retry-backoff":
      return {
        label: inOutage ? "order_outage" : "healthy_or_recovery",
        dedupe: "online",
        causalOrder: inOutage ? "offline" : "online",
      };
    case "monitor-dual-outage":
      return {
        label: inOutage ? "dual_outage" : "healthy_or_recovery",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: inOutage ? "offline" : "online",
      };
    case "monitor-recovery-through-dedupe":
      return {
        label: inOutage ? "dedupe_outage_then_replay" : "recovery_through_dedupe",
        dedupe: inOutage ? "offline" : "online",
        causalOrder: "online",
      };
    default:
      return {
        label: "healthy",
        dedupe: "online",
        causalOrder: "online",
      };
  }
}

function deriveOutageWindow(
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
