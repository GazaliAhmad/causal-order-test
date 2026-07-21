export type CanonicalMonitorScenarioId =
  | "monitor-healthy-rolling-4h"
  | "monitor-transport-outage-burst"
  | "monitor-dedupe-outage"
  | "monitor-order-outage"
  | "monitor-dual-outage"
  | "monitor-replay-retry-backoff";

export type MonitorScenarioKind =
  | "healthy"
  | "transport_outage"
  | "dedupe_bypass"
  | "order_outage"
  | "dual_outage"
  | "replay_retry";

export interface MonitorScenarioDefinition {
  id: CanonicalMonitorScenarioId;
  kind: MonitorScenarioKind;
  aliases: readonly string[];
}

export const monitorScenarioDefinitions: readonly MonitorScenarioDefinition[] =
  Object.freeze([
    {
      id: "monitor-healthy-rolling-4h",
      kind: "healthy",
      aliases: [],
    },
    {
      id: "monitor-transport-outage-burst",
      kind: "transport_outage",
      aliases: [],
    },
    {
      id: "monitor-dedupe-outage",
      kind: "dedupe_bypass",
      aliases: ["monitor-dedupe-bypass"],
    },
    {
      id: "monitor-order-outage",
      kind: "order_outage",
      aliases: ["monitor-recovery-through-dedupe"],
    },
    {
      id: "monitor-dual-outage",
      kind: "dual_outage",
      aliases: [],
    },
    {
      id: "monitor-replay-retry-backoff",
      kind: "replay_retry",
      aliases: [],
    },
  ]);

const definitionsById = new Map<string, MonitorScenarioDefinition>();
for (const definition of monitorScenarioDefinitions) {
  definitionsById.set(definition.id, definition);
  for (const alias of definition.aliases) {
    definitionsById.set(alias, definition);
  }
}

export function resolveMonitorScenario(
  scenarioId: string | null,
): MonitorScenarioDefinition | null {
  if (scenarioId === null) {
    return null;
  }

  const definition = definitionsById.get(scenarioId);
  if (!definition) {
    throw new Error(
      `Unsupported monitor scenario: ${scenarioId}. Supported scenarios: ${monitorScenarioDefinitions
        .flatMap((entry) => [entry.id, ...entry.aliases])
        .join(", ")}`,
    );
  }
  return definition;
}

export function resolveMonitorScenarioId(
  scenarioId: string | null,
): CanonicalMonitorScenarioId | null {
  return resolveMonitorScenario(scenarioId)?.id ?? null;
}
