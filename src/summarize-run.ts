#!/usr/bin/env node
import { readFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { readdirSync, statSync } from "node:fs";
import { resolve } from "node:path";

const RUNS_DIR = resolve("artifacts/runs");

type JsonRecord = Record<string, any>;
type SummaryKind = "adapter-runtime" | "wallclock-transport";

interface NormalizedSummary {
  kind: SummaryKind;
  status: string;
  model: string;
  profileName: string;
  profileSource: string;
  generated: number;
  delivered: number;
  accepted: number;
  dropped: number;
  duplicatesInjected: number;
  ordered: number;
  anomalies: number;
  late: number;
  errors: number;
  warnings: number;
  byType: JsonRecord;
  sampleAnomalies: JsonRecord[];
  maxQueue: number;
  wallElapsedMs: number;
  startedAtIso: string;
  finishedAtIso: string;
  transportNodeStats: JsonRecord;
  currentDedupeCacheSize: number;
}

function main(): void {
  const pathArg = process.argv.slice(2).find((token) => token !== "--help");

  if (process.argv.includes("--help")) {
    printHelp();
    return;
  }

  resolveSummaryPath(pathArg)
    .then(async (summaryPath) => {
      const summary = JSON.parse(await readFile(summaryPath, "utf8")) as JsonRecord;
      const runDir = resolve(summaryPath, "..");
      const runtimeConfig = await loadOptionalJson(resolve(runDir, "run-config.json"));
      const heartbeats = await loadPreferredNdjson(runDir, [
        "heartbeats.ndjson",
        "heartbeat.ndjson",
      ]);
      const lifecycle = await loadNdjson(resolve(runDir, "lifecycle.ndjson"));
      const monitorHealth = await loadNdjson(resolve(runDir, "monitor-health.ndjson"));
      const monitorReplay = await loadNdjson(resolve(runDir, "monitor-replay.ndjson"));
      console.log(
        buildReport(
          runDir,
          summary,
          runtimeConfig,
          heartbeats,
          lifecycle,
          monitorHealth,
          monitorReplay,
        ),
      );
    })
    .catch((error) => {
      console.error(error instanceof Error ? error.message : String(error));
      process.exitCode = 1;
    });
}

function printHelp(): void {
  console.log("usage: causal-order-testing-summary [path]");
  console.log("");
  console.log("Print a human-readable report for the latest or selected run.");
  console.log("");
  console.log("positional arguments:");
  console.log("  path        Optional path to a run directory or summary.json.");
}

async function resolveSummaryPath(pathArg?: string): Promise<string> {
  if (!pathArg) {
    const latest = findLatestRun(RUNS_DIR);
    if (!latest) {
      throw new Error(`No run folders found in ${RUNS_DIR}`);
    }
    return resolve(latest, "summary.json");
  }

  const path = resolve(pathArg);
  const summaryPath = path.endsWith(".json") ? path : resolve(path, "summary.json");

  if (!existsSync(summaryPath)) {
    throw new Error(`Summary file not found: ${summaryPath}`);
  }

  return summaryPath;
}

function findLatestRun(runsDir: string): string | null {
  if (!existsSync(runsDir)) {
    return null;
  }

  const candidates: Array<{ modifiedMs: number; path: string }> = [];
  for (const entry of readdirSync(runsDir, { withFileTypes: true })) {
    if (!entry.isDirectory()) {
      continue;
    }

    const path = resolve(runsDir, entry.name);
    const summaryPath = resolve(path, "summary.json");
    if (!existsSync(summaryPath)) {
      continue;
    }

    candidates.push({
      modifiedMs: statSync(summaryPath).mtimeMs,
      path,
    });
  }

  candidates.sort((left, right) => right.modifiedMs - left.modifiedMs);
  return candidates[0]?.path ?? null;
}

async function loadNdjson(path: string): Promise<JsonRecord[]> {
  if (!existsSync(path)) {
    return [];
  }

  const rows: JsonRecord[] = [];
  for (const line of (await readFile(path, "utf8")).split(/\r?\n/)) {
    if (line.trim()) {
      rows.push(JSON.parse(line) as JsonRecord);
    }
  }
  return rows;
}

async function loadPreferredNdjson(runDir: string, filenames: string[]): Promise<JsonRecord[]> {
  for (const filename of filenames) {
    const path = resolve(runDir, filename);
    if (existsSync(path)) {
      return loadNdjson(path);
    }
  }

  return [];
}

async function loadOptionalJson(path: string): Promise<JsonRecord | null> {
  if (!existsSync(path)) {
    return null;
  }

  return JSON.parse(await readFile(path, "utf8")) as JsonRecord;
}

function buildReport(
  runDir: string,
  summary: JsonRecord,
  runtimeConfig: JsonRecord | null,
  heartbeats: JsonRecord[],
  lifecycle: JsonRecord[],
  monitorHealth: JsonRecord[],
  monitorReplay: JsonRecord[],
): string {
  const dedupe = summary.dedupe ?? {};
  const monitor = summary.monitor ?? null;
  const normalized = normalizeSummary(summary);
  const hasDedupeTelemetry = Object.keys(dedupe).length > 0;
  const dedupeWindow = resolveDedupeWindow(summary, runtimeConfig);

  const status = normalized.status;
  const model = normalized.model;
  const profileName = normalized.profileName;
  const profileSource = normalized.profileSource;
  const generated = normalized.generated;
  const delivered = normalized.delivered;
  const accepted = normalized.accepted;
  const dropped = normalized.dropped;
  const duplicatesInjected = normalized.duplicatesInjected;
  const ordered = normalized.ordered;
  const anomalies = normalized.anomalies;
  const late = normalized.late;
  const errors = normalized.errors;
  const warnings = normalized.warnings;
  const byType = normalized.byType;
  const sampleAnomalies = normalized.sampleAnomalies;
  const maxQueue = normalized.maxQueue;
  const wallElapsedMs = normalized.wallElapsedMs;

  let peakRssMb: number | null = null;
  let lastRssMb: number | null = null;
  if (heartbeats.length > 0) {
    peakRssMb =
      Math.max(
        ...heartbeats.map((row) =>
          Number(row.rssBytes ?? row.process?.rssBytes ?? 0),
        ),
        0,
      ) /
      (1024 * 1024);
    lastRssMb =
      Number(heartbeats.at(-1)?.rssBytes ?? heartbeats.at(-1)?.process?.rssBytes ?? 0) /
      (1024 * 1024);
  } else if (normalized.kind === "wallclock-transport") {
    peakRssMb = Number(summary.process?.rssBytes?.maxRssBytes ?? 0) / (1024 * 1024);
    lastRssMb = Number(summary.process?.rssBytes?.finalRssBytes ?? 0) / (1024 * 1024);
  }
  const peakDedupeCacheSize = Math.max(
    normalized.currentDedupeCacheSize,
    ...heartbeats.map((row) =>
      Number(row.dedupe?.currentCacheSize ?? row.dedupe?.cacheSize ?? 0),
    ),
  );

  const { assessment, reasons } = assessRun({
    status,
    errors,
    late,
    anomalies,
    generated,
    maxQueue,
    delivered,
    accepted,
    ordered,
    dedupeWindow,
  });
  const outcomeLine = describeOutcome({ status, assessment });
  const verdict = deriveVerdict({ status, assessment, dedupeWindow });
  const realWorldMeaning = describeRealWorldMeaning({
    verdict,
    late,
    errors,
    maxQueue,
    hasDedupeTelemetry,
    dedupeWindow,
  });
  const likelyOperatorAction = describeOperatorAction({
    verdict,
    errors,
    late,
    hasDedupeTelemetry,
    dedupeWindow,
  });

  const lines: string[] = [];
  lines.push(`Run: ${runDir.split(/[\\/]/).at(-1) ?? runDir}`);
  lines.push(`Path: ${runDir}`);
  lines.push(`Verdict: ${verdict}`);
  lines.push(`Status: ${status} | Assessment: ${assessment} | Model: ${model}`);
  lines.push(`Outcome: ${outcomeLine}`);
  lines.push(`Profile: ${profileName} | Source: ${profileSource}`);
  lines.push(
    `Timing: wall=${formatDurationMs(wallElapsedMs)} | started=${normalized.startedAtIso} | finished=${normalized.finishedAtIso}`,
  );
  lines.push(
    `Traffic: generated=${generated} | delivered=${delivered} | ordered=${ordered} | duplicates=${duplicatesInjected}`,
  );
  lines.push(
    `Anomalies: total=${anomalies} | late=${late} | warn=${warnings} | error=${errors}`,
  );
  lines.push(`Queue: max=${maxQueue}`);
  if (Object.keys(dedupe).length > 0) {
    lines.push("Validation:");
    for (const line of buildDedupeValidationLines({
      dedupe,
      dedupeWindow,
      generated,
      delivered,
      duplicatesInjected,
      peakDedupeCacheSize,
    })) {
      lines.push(`  - ${line}`);
    }

    const dedupeParts = [
      `accepted=${accepted}`,
      `dropped=${dropped}`,
      `cache=${normalized.currentDedupeCacheSize}`,
      `window=${Number(dedupe.activeWindowSeconds ?? 0)}s`,
    ];
    if (dedupeWindow.configuredFloorSeconds !== null) {
      dedupeParts.push(`configured_floor=${dedupeWindow.configuredFloorSeconds}s`);
    }
    if (dedupeWindow.configuredMaxSeconds !== null) {
      dedupeParts.push(`configured_max=${dedupeWindow.configuredMaxSeconds}s`);
    }
    if (dedupeWindow.violatesConfiguredFloor) {
      dedupeParts.push("config_drift=below_floor");
    }
    lines.push(
      `Dedupe: ${dedupeParts.join(" | ")}`,
    );
  }

  if (monitor && typeof monitor === "object" && monitor.enabled) {
    lines.push(
      `Monitor: replay=${String(monitor.replayState ?? "unknown")} | buffered=${Number(monitor.bufferedEvents ?? 0)} | toDedupe=${Number(monitor.forwardedToDedupe ?? 0)} | toOrder=${Number(monitor.forwardedToOrder ?? 0)}`,
    );
    const pendingRows = Number(monitor.pendingRows ?? monitor.lastSnapshot?.reservoir?.totalPendingRows ?? 0);
    const routingModes = monitor.routingModes ?? {};
    const deliveryModes = monitor.deliveryModes ?? {};
    lines.push(
      `Monitor routing: pending=${pendingRows} | modes=${Object.keys(routingModes).length > 0 ? Object.entries(routingModes).map(([key, value]) => `${key}:${value}`).join(", ") : "none"} | delivery=${Object.keys(deliveryModes).length > 0 ? Object.entries(deliveryModes).map(([key, value]) => `${key}:${value}`).join(", ") : "none"}`,
    );
    for (const line of buildMonitorReplayLines(monitor, monitorHealth, monitorReplay)) {
      lines.push(line);
    }
  }

  if (peakRssMb !== null && lastRssMb !== null) {
    lines.push(`Memory: last_rss=${lastRssMb.toFixed(1)}MB | peak_rss=${peakRssMb.toFixed(1)}MB`);
  }

  const nodeStats = normalized.transportNodeStats;
  if (Object.keys(nodeStats).length > 0) {
    lines.push("Nodes:");
    for (const nodeId of Object.keys(nodeStats).sort()) {
      const stats = nodeStats[nodeId] ?? {};
      if (normalized.kind === "wallclock-transport") {
        lines.push(
          `  ${nodeId}: generated=${Number(stats.generatedEvents ?? 0)} | sent=${Number(stats.sentEvents ?? 0)} | crossNodeDeps=${Number(stats.crossNodeDependencies ?? 0)} | sameNodeDeps=${Number(stats.sameNodeDependencies ?? 0)} | remoteHints=0 | maxPending=${Number(stats.maxPendingDeliveries ?? 0)}`,
        );
      } else {
        lines.push(
          `  ${nodeId}: generated=${Number(stats.generated ?? 0)} | sent=${Number(stats.sent ?? 0)} | crossNodeDeps=${Number(stats.crossNodeDependencies ?? 0)} | sameNodeDeps=${Number(stats.sameNodeDependencies ?? 0)} | remoteHints=${Number(stats.remoteHintsReceived ?? 0)} | maxPending=${Number(stats.maxPendingQueueDepth ?? 0)}`,
        );
      }
    }
  }

  if (reasons.length > 0) {
    lines.push("Why:");
    for (const reason of reasons) {
      lines.push(`  - ${reason}`);
    }
  }

  const errorBreakdown = buildErrorBreakdown(byType, errors, sampleAnomalies);
  if (errorBreakdown.length > 0) {
    lines.push("Error breakdown:");
    for (const line of errorBreakdown) {
      lines.push(`  - ${line}`);
    }
  }

  lines.push("Real-world meaning:");
  for (const line of realWorldMeaning) {
    lines.push(`  - ${line}`);
  }

  lines.push("Likely operator action:");
  for (const line of likelyOperatorAction) {
    lines.push(`  - ${line}`);
  }

  const lifecycleEvents = lifecycle
    .map((entry) => entry.event)
    .filter((entry) => typeof entry === "string");
  if (lifecycleEvents.length > 0) {
    lines.push(`Lifecycle: ${lifecycleEvents.join(", ")}`);
  }

  return lines.join("\n");
}

function buildMonitorReplayLines(
  monitor: JsonRecord,
  monitorHealth: JsonRecord[],
  monitorReplay: JsonRecord[],
): string[] {
  const lines: string[] = [];
  const analysis = deriveMonitorAnalysis(monitor);
  const phaseBits = [
    `normal=${formatYesNo(analysis.sawNormalFlow)}`,
    `dedupe_bypass=${formatYesNo(analysis.sawDedupeBypass)}`,
    `order_buffer_only=${formatYesNo(analysis.sawOrderBufferOnly)}`,
    `replay=${formatYesNo(analysis.sawReplayThroughDedupe)}`,
    `drained=${formatYesNo(analysis.endedDrained)}`,
  ];
  lines.push(`Monitor phases: ${phaseBits.join(" | ")}`);
  if (
    analysis.replayFailureInjected ||
    analysis.replayConsecutiveFailureCount > 0 ||
    analysis.retryWaitingRows > 0 ||
    analysis.replayNextRetryAt !== null
  ) {
    lines.push(
      `Monitor retry: injected=${formatYesNo(Boolean(analysis.replayFailureInjected))} | failures=${Number(analysis.replayConsecutiveFailureCount ?? 0)} | waiting=${Number(analysis.retryWaitingRows ?? 0)} | nextRetryAt=${formatBigintLike(analysis.replayNextRetryAt)}`,
    );
  }

  const replayLifecycle = summarizeReplayLifecycle(monitorReplay);
  if (replayLifecycle.path.length > 0) {
    lines.push(`Monitor replay path: ${replayLifecycle.path.join(" -> ")}`);
    lines.push(
      `Monitor replay sessions: started=${replayLifecycle.startedSessions} | completed=${replayLifecycle.completedSessions} | failed=${replayLifecycle.failedSessions}`,
    );
    if (replayLifecycle.failedSessions > 0 || replayLifecycle.latestFailedNextRetryAt !== null) {
      lines.push(
        `Monitor replay failures: failed=${replayLifecycle.failedSessions} | latestNextRetryAt=${formatBigintLike(replayLifecycle.latestFailedNextRetryAt)}`,
      );
    }
  } else if (monitor.replayState !== undefined) {
    lines.push(`Monitor replay path: ${String(monitor.replayState)}`);
  }

  const transitionSummary = summarizeScenarioTransitions(monitorHealth);
  if (transitionSummary.length > 0) {
    lines.push(`Monitor transitions: ${transitionSummary.join(" | ")}`);
  }

  return lines;
}

function deriveMonitorAnalysis(monitor: JsonRecord): {
  sawNormalFlow: boolean;
  sawDedupeBypass: boolean;
  sawOrderBufferOnly: boolean;
  sawReplayThroughDedupe: boolean;
  endedDrained: boolean;
  retryWaitingRows: number;
  replayNextRetryAt: unknown;
  replayConsecutiveFailureCount: number;
  replayFailureInjected: boolean;
} {
  const analysis = monitor.analysis ?? {};
  const routingModes = monitor.routingModes ?? {};
  const deliveryModes = monitor.deliveryModes ?? {};
  const pendingRows = Number(
    monitor.pendingRows ?? monitor.lastSnapshot?.reservoir?.totalPendingRows ?? 0,
  );
  const retryWaitingRows = Number(
    monitor.retryWaitingRows ?? monitor.lastSnapshot?.reservoir?.retryWaitingRows ?? 0,
  );

  return {
    sawNormalFlow:
      Boolean(analysis.sawNormalFlow) || Number(routingModes.normal ?? 0) > 0,
    sawDedupeBypass:
      Boolean(analysis.sawDedupeBypass) ||
      Number(routingModes.dedupe_bypass_throttled ?? 0) > 0 ||
      Number(deliveryModes.dedupe_bypass_throttled ?? 0) > 0 ||
      Number(monitor.forwardedToOrder ?? 0) > 0,
    sawOrderBufferOnly:
      Boolean(analysis.sawOrderBufferOnly) ||
      Number(routingModes.order_buffer_only ?? 0) > 0,
    sawReplayThroughDedupe:
      Boolean(analysis.sawReplayThroughDedupe) ||
      Number(routingModes.replay_through_dedupe ?? 0) > 0,
    endedDrained: Boolean(analysis.endedDrained) || pendingRows === 0,
    retryWaitingRows,
    replayNextRetryAt:
      analysis.replayNextRetryAt ??
      monitor.replayNextRetryAt ??
      monitor.lastReplaySnapshot?.nextRetryAt ??
      null,
    replayConsecutiveFailureCount: Number(
      analysis.replayConsecutiveFailureCount ??
        monitor.replayConsecutiveFailureCount ??
        monitor.lastReplaySnapshot?.consecutiveFailureCount ??
        0,
    ),
    replayFailureInjected: Boolean(
      analysis.replayFailureInjected ?? monitor.replayFailureInjected,
    ),
  };
}

function formatBigintLike(value: unknown): string {
  if (value === null || value === undefined) {
    return "n/a";
  }
  return String(value);
}

function summarizeReplayLifecycle(rows: JsonRecord[]): {
  path: string[];
  startedSessions: number;
  completedSessions: number;
  failedSessions: number;
  latestFailedNextRetryAt: unknown;
} {
  const path: string[] = [];
  let previousState: string | null = null;
  let startedSessions = 0;
  let completedSessions = 0;
  let failedSessions = 0;
  let latestFailedNextRetryAt: unknown = null;

  for (const row of rows) {
    const state = row.snapshot?.state;
    if (typeof state !== "string") {
      continue;
    }

    if (state !== previousState) {
      if (!path.includes(state)) {
        path.push(state);
      }
      if (state === "running") {
        startedSessions += 1;
      }
      if (state === "completed") {
        completedSessions += 1;
      }
      if (state === "failed") {
        failedSessions += 1;
        latestFailedNextRetryAt = row.snapshot?.nextRetryAt ?? latestFailedNextRetryAt;
      }
      previousState = state;
    }
  }

  return {
    path,
    startedSessions,
    completedSessions,
    failedSessions,
    latestFailedNextRetryAt,
  };
}

function summarizeScenarioTransitions(rows: JsonRecord[]): string[] {
  const byComponent = new Map<string, string[]>();

  for (const row of rows) {
    if (row.event !== "scenario_transition") {
      continue;
    }

    const component = typeof row.component === "string" ? row.component : null;
    const state = typeof row.state === "string" ? row.state : null;
    if (!component || !state) {
      continue;
    }

    const sequence = byComponent.get(component) ?? [];
    if (sequence.at(-1) !== state) {
      sequence.push(state);
    }
    byComponent.set(component, sequence);
  }

  return [...byComponent.entries()]
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([component, sequence]) => `${component}=${sequence.join(" -> ")}`);
}

function formatYesNo(value: unknown): string {
  return value ? "yes" : "no";
}

function detectSummaryKind(summary: JsonRecord): SummaryKind {
  if (
    summary?.generator &&
    summary?.ordering &&
    summary?.timing?.wallStartedAtIso !== undefined
  ) {
    return "wallclock-transport";
  }

  return "adapter-runtime";
}

function normalizeSummary(summary: JsonRecord): NormalizedSummary {
  const kind = detectSummaryKind(summary);

  if (kind === "wallclock-transport") {
    const outcome = summary.outcome ?? {};
    const timing = summary.timing ?? {};
    const config = summary.config ?? {};
    const generator = summary.generator ?? {};
    const transport = summary.transport ?? {};
    const ordering = summary.ordering ?? {};
    const dedupe = summary.dedupe ?? {};

    return {
      kind,
      status: String(outcome.status ?? "unknown"),
      model: "transport_adapter",
      profileName: String(config.profile ?? "unknown"),
      profileSource: String(config.profileSource ?? "repo wall-clock harness"),
      generated: Number(generator.generatedEvents ?? 0),
      delivered: Number(transport.receivedEvents ?? generator.sentEvents ?? 0),
      accepted: Number(dedupe.acceptedEvents ?? 0),
      dropped: Number(dedupe.droppedDuplicates ?? 0),
      duplicatesInjected: Number(generator.duplicatesInjected ?? 0),
      ordered: Number(ordering.orderedEvents ?? 0),
      anomalies: Number(ordering.anomalies ?? 0),
      late: Number(ordering.byAnomalyType?.late_arrival ?? 0),
      errors: Number(ordering.byAnomalySeverity?.error ?? 0),
      warnings: Number(ordering.byAnomalySeverity?.warning ?? 0),
      byType: ordering.byAnomalyType ?? {},
      sampleAnomalies: [],
      maxQueue: Number(transport.maxEventQueueDepth ?? 0),
      wallElapsedMs: Number(timing.wallElapsedMs ?? 0),
      startedAtIso: String(timing.wallStartedAtIso ?? "unknown"),
      finishedAtIso: String(timing.wallEndedAtIso ?? "unknown"),
      transportNodeStats: generator.perNode ?? {},
      currentDedupeCacheSize: Number(dedupe.cacheSize ?? 0),
    };
  }

  const outcome = summary.outcome ?? {};
  const timing = summary.timing ?? {};
  const config = summary.config ?? {};
  const stream = summary.stream ?? {};
  const simulation = summary.simulation ?? {};
  const transport = summary.transport ?? {};
  const dedupe = summary.dedupe ?? {};

  return {
    kind,
    status: String(outcome.status ?? "unknown"),
    model: String(config.model ?? "single_process"),
    profileName: String(config.profileName ?? "unknown"),
    profileSource: String(config.profileSource ?? "unknown"),
    generated: Number(simulation.generated ?? 0),
    delivered: Number(
      simulation.delivered ?? transport.receivedEvents ?? simulation.sent ?? 0,
    ),
    accepted: Number(dedupe.acceptedEvents ?? 0),
    dropped: Number(dedupe.droppedDuplicates ?? 0),
    duplicatesInjected: Number(simulation.duplicatesInjected ?? 0),
    ordered: Number(stream.orderedEvents ?? 0),
    anomalies: Number(stream.anomalies ?? 0),
    late: Number(stream.byAnomalyType?.late_arrival ?? 0),
    errors: Number(stream.byAnomalySeverity?.error ?? 0),
    warnings: Number(stream.byAnomalySeverity?.warning ?? 0),
    byType: stream.byAnomalyType ?? {},
    sampleAnomalies: summary.samples?.anomalies ?? [],
    maxQueue: Number(
      simulation.maxQueueDepth ?? simulation.maxPendingQueueDepth ?? 0,
    ),
    wallElapsedMs: Number(timing.wallElapsedMs ?? 0),
    startedAtIso: String(timing.startedAtIso ?? "unknown"),
    finishedAtIso: String(timing.finishedAtIso ?? "unknown"),
    transportNodeStats: transport.nodeStats ?? {},
    currentDedupeCacheSize: Number(dedupe.currentCacheSize ?? 0),
  };
}

function resolveDedupeWindow(
  summary: JsonRecord,
  runtimeConfig: JsonRecord | null,
): {
  activeWindowSeconds: number | null;
  configuredFloorSeconds: number | null;
  configuredMaxSeconds: number | null;
  violatesConfiguredFloor: boolean;
} {
  const dedupe = summary.dedupe ?? {};
  const dedupeConfig =
    summary.config?.dedupeConfig ?? runtimeConfig?.dedupeConfig ?? {};
  const activeWindowSeconds = toFiniteNumberOrNull(dedupe.activeWindowSeconds);
  const configuredFloorSeconds = toFiniteNumberOrNull(dedupeConfig.slidingWindowSeconds);
  const configuredMaxSeconds = toFiniteNumberOrNull(
    dedupeConfig.maxSlidingWindowSeconds,
  );

  return {
    activeWindowSeconds,
    configuredFloorSeconds,
    configuredMaxSeconds,
    violatesConfiguredFloor:
      activeWindowSeconds !== null &&
      configuredFloorSeconds !== null &&
      activeWindowSeconds + 1e-9 < configuredFloorSeconds,
  };
}

function toFiniteNumberOrNull(value: unknown): number | null {
  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function buildDedupeValidationLines(input: {
  dedupe: JsonRecord;
  dedupeWindow: {
    activeWindowSeconds: number | null;
    configuredFloorSeconds: number | null;
    configuredMaxSeconds: number | null;
    violatesConfiguredFloor: boolean;
  };
  generated: number;
  delivered: number;
  duplicatesInjected: number;
  peakDedupeCacheSize: number;
}): string[] {
  const accepted = Number(input.dedupe.acceptedEvents ?? 0);
  const dropped = Number(input.dedupe.droppedDuplicates ?? 0);
  const currentCacheSize = Number(
    input.dedupe.currentCacheSize ?? input.dedupe.cacheSize ?? 0,
  );
  const pressureRatio = accepted > 0 ? input.peakDedupeCacheSize / accepted : 0;

  const lines: string[] = [];

  if (input.dedupeWindow.violatesConfiguredFloor) {
    lines.push(
      `dedupe config: invalid (active window ${input.dedupeWindow.activeWindowSeconds}s below configured floor ${input.dedupeWindow.configuredFloorSeconds}s)`,
    );
  } else if (
    input.dedupeWindow.activeWindowSeconds !== null &&
    input.dedupeWindow.configuredFloorSeconds !== null
  ) {
    const upperBound =
      input.dedupeWindow.configuredMaxSeconds === null
        ? "unbounded"
        : `${input.dedupeWindow.configuredMaxSeconds}s`;
    lines.push(
      `dedupe config: ok (active window ${input.dedupeWindow.activeWindowSeconds}s within configured ${input.dedupeWindow.configuredFloorSeconds}s..${upperBound})`,
    );
  } else if (input.dedupeWindow.activeWindowSeconds !== null) {
    lines.push(
      `dedupe config: observed (active window ${input.dedupeWindow.activeWindowSeconds}s)`,
    );
  }

  if (accepted === 0 && input.generated > 0) {
    lines.push("dedupe traffic: suspicious (generated load was present, but no events were accepted)");
  } else if (accepted === 0) {
    lines.push("dedupe traffic: suspicious (no accepted events were recorded)");
  } else if (input.delivered > 0 && accepted + dropped !== input.delivered) {
    lines.push(
      `dedupe traffic: suspicious (accepted ${accepted} plus dropped ${dropped} diverged from delivered ${input.delivered})`,
    );
  } else {
    lines.push(`dedupe traffic: ok (accepted ${accepted} events)`);
  }

  if (input.duplicatesInjected > 0 && dropped === 0) {
    lines.push(
      `dedupe suppression: warning (${input.duplicatesInjected} duplicates were injected, but none were dropped)`,
    );
  } else if (input.duplicatesInjected > 0) {
    lines.push(
      `dedupe suppression: active (dropped ${dropped} duplicates with ${input.duplicatesInjected} injected)`,
    );
  } else if (dropped > 0) {
    lines.push(
      `dedupe suppression: active (dropped ${dropped} duplicates without injected-load metadata)`,
    );
  } else {
    lines.push("dedupe suppression: not exercised (no dropped duplicates were recorded)");
  }

  if (accepted === 0) {
    lines.push(`dedupe pressure: unknown (cache=${currentCacheSize}, peak=${input.peakDedupeCacheSize})`);
  } else if (pressureRatio >= 0.01) {
    lines.push(
      `dedupe pressure: warning (peak cache ${input.peakDedupeCacheSize} ids, ${formatPercent(pressureRatio)} of accepted volume)`,
    );
  } else if (pressureRatio >= 0.002) {
    lines.push(
      `dedupe pressure: noticeable (peak cache ${input.peakDedupeCacheSize} ids, ${formatPercent(pressureRatio)} of accepted volume)`,
    );
  } else {
    lines.push(
      `dedupe pressure: controlled (cache=${currentCacheSize}, peak=${input.peakDedupeCacheSize})`,
    );
  }

  return lines;
}

function assessRun(input: {
  status: string;
  errors: number;
  late: number;
  anomalies: number;
  generated: number;
  maxQueue: number;
  delivered: number;
  accepted: number;
  ordered: number;
  dedupeWindow: {
    activeWindowSeconds: number | null;
    configuredFloorSeconds: number | null;
    configuredMaxSeconds: number | null;
    violatesConfiguredFloor: boolean;
  };
}): { assessment: string; reasons: string[] } {
  const reasons: string[] = [];

  if (input.status === "failed") {
    reasons.push("the run ended with a failed status");
    return { assessment: "failed", reasons };
  }

  if (input.dedupeWindow.violatesConfiguredFloor) {
    reasons.push(
      `active dedupe window fell below the configured floor (${input.dedupeWindow.activeWindowSeconds}s < ${input.dedupeWindow.configuredFloorSeconds}s)`,
    );
  }

  if (input.errors > 0) {
    reasons.push(`${input.errors} error-level anomalies were recorded`);
  }

  if (input.late > 0 && input.delivered > 0) {
    const lateRatio = input.late / input.delivered;
    if (lateRatio >= 0.5) {
      reasons.push(
        `late arrivals were very high (${input.late} of ${input.delivered}, ${lateRatio.toLocaleString(undefined, { style: "percent", maximumFractionDigits: 0 })})`,
      );
    } else if (lateRatio >= 0.2) {
      reasons.push(
        `late arrivals were elevated (${input.late} of ${input.delivered}, ${lateRatio.toLocaleString(undefined, { style: "percent", maximumFractionDigits: 0 })})`,
      );
    }
  }

  if (input.maxQueue > 0 && input.generated > 0) {
    const queueRatio = input.maxQueue / input.generated;
    if (queueRatio >= 0.5) {
      reasons.push(
        `queue backlog grew large relative to generated volume (${input.maxQueue})`,
      );
    } else if (queueRatio >= 0.2) {
      reasons.push(`queue backlog was noticeable (${input.maxQueue})`);
    }
  }

  const orderingInputCount = input.accepted > 0 ? input.accepted : input.delivered;
  if (input.ordered < orderingInputCount) {
    const source = input.accepted > 0 ? "accepted" : "delivered";
    reasons.push(`ordered count ended below ${source} count`);
  }

  if (input.status === "interrupted") {
    reasons.push("the run was interrupted before a normal completion");
  }

  if (input.status === "completed" && reasons.length === 0 && input.anomalies === 0) {
    return {
      assessment: "healthy",
      reasons: ["the run completed cleanly with no recorded anomalies"],
    };
  }

  if (input.status === "completed" && reasons.length === 0) {
    return {
      assessment: "healthy",
      reasons: ["the run completed and only low-signal anomalies were recorded"],
    };
  }

  if (input.status === "completed") {
    if (input.dedupeWindow.violatesConfiguredFloor) {
      return { assessment: "invalid", reasons };
    }
    return { assessment: "degraded", reasons };
  }

  return { assessment: input.status, reasons };
}

function describeOutcome(input: { status: string; assessment: string }): string {
  if (input.status === "failed") {
    return "choked";
  }
  if (input.status === "interrupted") {
    return "interrupted before a normal finish";
  }
  if (input.status === "completed" && input.assessment === "healthy") {
    return "survived cleanly";
  }
  if (input.status === "completed" && input.assessment === "degraded") {
    return "survived but stressed";
  }
  if (input.status === "completed" && input.assessment === "invalid") {
    return "completed, but not under the configured dedupe window";
  }
  return `${input.status} (${input.assessment})`;
}

function deriveVerdict(input: {
  status: string;
  assessment: string;
  dedupeWindow: {
    activeWindowSeconds: number | null;
    configuredFloorSeconds: number | null;
    configuredMaxSeconds: number | null;
    violatesConfiguredFloor: boolean;
  };
}): string {
  if (input.status === "failed") {
    return "FAIL";
  }
  if (input.status === "interrupted") {
    return "INTERRUPTED";
  }
  if (input.status === "completed" && input.dedupeWindow.violatesConfiguredFloor) {
    return "INVALID CONFIG";
  }
  if (input.status === "completed" && input.assessment === "healthy") {
    return "PASS";
  }
  if (input.status === "completed" && input.assessment === "degraded") {
    return "PASS WITH STRESS";
  }
  return input.status.toUpperCase();
}

function buildErrorBreakdown(
  byType: JsonRecord,
  totalErrors: number,
  sampleAnomalies: JsonRecord[],
): string[] {
  if (totalErrors <= 0) {
    return [];
  }

  const observedErrorTypes = new Set(
    sampleAnomalies
      .filter((entry) => entry.severity === "error" && entry.type)
      .map((entry) => String(entry.type)),
  );

  const knownErrorTypes = ["duplicate_event", "invalid_clock", "causal_inversion"];
  const breakdown: string[] = [];

  for (const anomalyType of knownErrorTypes) {
    if (observedErrorTypes.has(anomalyType) || Number(byType[anomalyType] ?? 0) > 0) {
      breakdown.push(`${anomalyType}: ${Number(byType[anomalyType] ?? 0)}`);
    }
  }

  const otherTypes = [...observedErrorTypes]
    .filter((key) => !knownErrorTypes.includes(key) && Number(byType[key] ?? 0) > 0)
    .sort();

  for (const anomalyType of otherTypes) {
    breakdown.push(`${anomalyType}: ${Number(byType[anomalyType] ?? 0)}`);
  }

  return breakdown;
}

function describeRealWorldMeaning(input: {
  verdict: string;
  late: number;
  errors: number;
  maxQueue: number;
  hasDedupeTelemetry: boolean;
  dedupeWindow: {
    activeWindowSeconds: number | null;
    configuredFloorSeconds: number | null;
    configuredMaxSeconds: number | null;
    violatesConfiguredFloor: boolean;
  };
}): string[] {
  if (input.verdict === "INVALID CONFIG") {
    return [
      "the runtime completed, but the validation signals show the dedupe layer did not stay within the requested config",
      "the observed dedupe window drifted below the configured floor, so this run is not a trustworthy tuning result",
      "duplicate leakage and anomaly outcomes may reflect the drifted live window rather than the intended manual setting",
    ];
  }

  if (input.verdict === "PASS") {
    const meaning = [
      "the runtime stayed up and the run looked operationally healthy",
      "the ordering layer handled the simulated workload without notable distress",
    ];
    if (input.hasDedupeTelemetry && !input.dedupeWindow.violatesConfiguredFloor) {
      meaning.unshift("the validation signals stayed within the configured dedupe behavior");
    }
    return meaning;
  }

  if (input.verdict === "PASS WITH STRESS") {
    const meaning = input.hasDedupeTelemetry && !input.dedupeWindow.violatesConfiguredFloor
      ? [
          "the validation signals stayed within the configured dedupe behavior, so the degraded reading reflects workload strain rather than config drift",
          "the runtime stayed up and continued processing, but the workload exposed operational strain",
          "this is closer to a degraded production period than a clean healthy one",
        ]
      : [
          "the runtime stayed up and continued processing, but the workload exposed operational strain",
          "this is closer to a degraded production period than a clean healthy one",
        ];
    if (input.errors > 0) {
      meaning.push("error-level anomalies suggest something would deserve operator review");
    }
    if (input.late > 0) {
      meaning.push("late arrivals or replay-like behavior were visible under load");
    }
    if (input.maxQueue > 0) {
      meaning.push("backlog built up enough to be worth watching in a real deployment");
    }
    return meaning;
  }

  if (input.verdict === "FAIL") {
    return [
      "the runtime did not complete normally under the tested conditions",
      "in production this would be treated as a service-impacting failure or choke point",
    ];
  }

  if (input.verdict === "INTERRUPTED") {
    return ["the run ended before a normal completion, so health conclusions are incomplete"];
  }

  return ["the run finished in an unclassified state"];
}

function describeOperatorAction(input: {
  verdict: string;
  errors: number;
  late: number;
  hasDedupeTelemetry: boolean;
  dedupeWindow: {
    activeWindowSeconds: number | null;
    configuredFloorSeconds: number | null;
    configuredMaxSeconds: number | null;
    violatesConfiguredFloor: boolean;
  };
}): string[] {
  if (input.verdict === "INVALID CONFIG") {
    return [
      "treat the validation failure as the primary issue and rerun after fixing the dedupe window enforcement",
      "compare configured floor versus observed active window before trusting any workload interpretation",
      "do not tighten the dedupe window based on this result because the runtime already drifted below the requested floor",
    ];
  }

  if (input.verdict === "PASS") {
    if (input.hasDedupeTelemetry) {
      return [
        "record the run as healthy only after confirming the Validation section stayed within the configured dedupe behavior",
        "keep the summary for baseline comparison",
      ];
    }
    return ["record the run as healthy and keep the summary for baseline comparison"];
  }

  if (input.verdict === "PASS WITH STRESS") {
    const actions = input.hasDedupeTelemetry
      ? [
          "start with the Validation section so you confirm the dedupe config, traffic, suppression, and pressure signals before reading the anomaly totals",
          "inspect anomaly types in anomalies.ndjson before treating the profile as production-ready",
          "compare this run against cleaner baseline runs to see whether the stress level is expected",
        ]
      : [
          "this run lacks dedupe validation telemetry, so avoid treating it as a final tuning baseline",
          "inspect anomaly types in anomalies.ndjson before treating the profile as production-ready",
          "compare this run against cleaner baseline runs to see whether the stress level is expected",
        ];
    if (input.errors > 0) {
      actions.push("focus next on the error-level anomalies because they drove the degraded verdict");
    }
    if (input.late > 0) {
      actions.push("review lateness and queue settings to decide whether the profile is too harsh or the runtime is too tight");
    }
    return actions;
  }

  if (input.verdict === "FAIL") {
    return [
      "treat the run as a blocker and inspect lifecycle.ndjson, stderr logs, and anomaly output immediately",
      "reduce the profile or isolate the failing anomaly pattern before trusting a longer overnight run",
    ];
  }

  if (input.verdict === "INTERRUPTED") {
    return ["rerun the test to completion before drawing conclusions"];
  }

  return ["inspect the raw run artifacts for more detail"];
}

function formatDurationMs(milliseconds: number): string {
  if (milliseconds <= 0) {
    return "0s";
  }

  const totalSeconds = Math.floor(milliseconds / 1000);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  if (hours) {
    return `${hours}h${minutes.toString().padStart(2, "0")}m`;
  }
  if (minutes) {
    return `${minutes}m${seconds.toString().padStart(2, "0")}s`;
  }
  return `${seconds}s`;
}

function formatPercent(value: number): string {
  return value.toLocaleString(undefined, {
    style: "percent",
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });
}

main();
