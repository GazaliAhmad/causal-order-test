import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { DedupeGateway } from "@causal-order/dedupe";
import { TransportMonitorAdapter } from "@causal-order/monitor";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const runtimePath = resolve(repoRoot, ".build/src/adapter-runtime.js");
const adapterPath = resolve(
  repoRoot,
  "scripts/fixtures/delayed-stop-adapter.mjs",
);
const pipelinePath = resolve(
  repoRoot,
  "scripts/fixtures/delayed-stop-pipeline.mjs",
);
const root = await mkdtemp(join(tmpdir(), "causal-order-shutdown-contract-"));

try {
  for (let iteration = 1; iteration <= 3; iteration += 1) {
    await runLateUniqueCase(iteration);
  }
  await runPostStopCallbackCase();
  await verifyLegacyOrderFailsAndTerminalRecoveryPasses();
  await verifyLateDuplicateIsAcknowledged();
  process.stdout.write("Deterministic shutdown contract passed.\n");
} finally {
  await rm(root, { recursive: true, force: true });
}

async function runLateUniqueCase(iteration) {
  const outputDir = resolve(root, `late-unique-${iteration}`);
  const result = runRuntime(
    [
      "--adapter",
      adapterPath,
      "--pipeline",
      pipelinePath,
      "--monitor",
      "--duration",
      "3m",
      "--time-scale",
      "120",
      "--events-per-second",
      "4",
      "--report-every",
      "3m",
      "--max-tail-drain",
      "1m",
      "--profile",
      "monitor-order-outage",
      "--monitor-scenario",
      "monitor-order-outage",
      "--output-dir",
      outputDir,
      "--run-name",
      `late-unique-${iteration}`,
    ],
    "late-unique",
  );
  assert.equal(result.status, 0, formatFailure(result));
  const { runDir, summary } = await readSummary(outputDir);
  assert.equal(summary.outcome.verdict, "pass");
  assert.equal(summary.simulation.sent, summary.transport.receivedEvents);
  assert.equal(
    total(summary.dedupeDecisions.byReason),
    summary.transport.receivedEvents,
  );
  assert.equal(
    Number(summary.dedupeDecisions.byReason.accepted ?? 0) +
      Number(summary.dedupeDecisions.byReason.duplicate ?? 0),
    total(summary.dedupeDecisions.byReason),
  );
  assert.equal(summary.stream.orderedEvents, summary.dedupe.acceptedEvents);
  assert.equal(summary.stream.orderedEvents, summary.simulation.generated);
  assert.equal(summary.monitor.pendingRows, 0);
  assert.equal(summary.monitor.operationTracker.pendingOperations, 0);
  assert.equal(summary.monitor.lifecycleSnapshot.queueDepth, 0);
  assert.equal(summary.monitor.lifecycleFlush.status, "drained");
  assert.ok(summary.monitor.replayDeliveriesToDedupe > 0);

  const sequence = (await readFile(
    resolve(runDir, "shutdown-contract-sequence.ndjson"),
    "utf8",
  ))
    .trim()
    .split(/\r?\n/u)
    .filter(Boolean)
    .map((line) => JSON.parse(line).kind);
  assertOrderedSubsequence(sequence, [
    "ingress_stopped",
    "adapter_stop_started",
    "late_event_callback",
    "late_event_monitor_ingested",
    "adapter_stop_resolved",
    "monitor_operations_drained",
    "final_reconcile_started",
    "late_event_delivered_to_dedupe",
    "monitor_terminal",
    "lifecycle_drained",
    "event_queue_closed",
    "ordering_settled",
    "verdict_derived",
  ]);
}

async function runPostStopCallbackCase() {
  const outputDir = resolve(root, "post-stop-callback");
  const result = runRuntime(
    [
      "--adapter",
      adapterPath,
      "--duration",
      "30s",
      "--time-scale",
      "120",
      "--events-per-second",
      "4",
      "--report-every",
      "30s",
      "--max-tail-drain",
      "1m",
      "--profile",
      "expected-production-3way-mesh",
      "--output-dir",
      outputDir,
      "--run-name",
      "post-stop-callback",
    ],
    "post-stop-callback",
  );
  assert.notEqual(result.status, 0, "Post-stop callback unexpectedly passed");
  const { runDir, summary } = await readSummary(outputDir);
  assert.equal(summary.outcome.status, "failed");
  assert.equal(summary.outcome.verdict, "invalid_run");
  assert.equal(summary.shutdown.primaryFailure.state.callbackBoundaryViolated, true);
  assert.equal(summary.shutdown.transportCallbackBoundary, "closed");
  const sequence = (await readFile(
    resolve(runDir, "shutdown-contract-sequence.ndjson"),
    "utf8",
  ))
    .trim()
    .split(/\r?\n/u)
    .filter(Boolean)
    .map((line) => JSON.parse(line).kind);
  assertOrderedSubsequence(sequence, [
    "adapter_stop_started",
    "adapter_stop_resolved",
    "callback_after_stop_resolved",
  ]);
}

async function verifyLegacyOrderFailsAndTerminalRecoveryPasses() {
  let now = 1_000_000n;
  const ordered = [];
  const dedupe = new DedupeGateway({ nowProvider: () => now });
  const monitor = new TransportMonitorAdapter(
    {
      deliverToDedupe(event) {
        const result = dedupe.filterWithResult(event);
        if (result.accepted) ordered.push(event.id);
      },
      deliverToOrder() {
        assert.fail("Order-outage replay must not bypass dedupe");
      },
    },
    { now: () => now },
  );
  monitor.updateComponentHealth("causal-order", { state: "offline" });
  await monitor.ingest(createEvent("legacy-late", ++now));

  const legacySnapshot = monitor.getSnapshot();
  assert.equal(legacySnapshot.reservoir.totalPendingRows, 1);
  assert.equal(ordered.length, 0);
  assert.notEqual(ordered.length, 1, "Legacy shutdown order unexpectedly passed");

  monitor.updateComponentHealth("causal-order", { state: "online" });
  for (let index = 0; index < 2; index += 1) {
    monitor.observeHeartbeat("dedupe", ++now);
    monitor.observeHeartbeat("causal-order", ++now);
  }
  for (let pass = 0; pass < 4; pass += 1) {
    await monitor.reconcileRecovery(10);
    if (monitor.getSnapshot().reservoir.totalPendingRows === 0) break;
  }
  for (let index = 0; index < 2; index += 1) {
    monitor.observeHeartbeat("dedupe", ++now);
    monitor.observeHeartbeat("causal-order", ++now);
  }
  assert.equal(monitor.getSnapshot().reservoir.totalPendingRows, 0);
  assert.equal(monitor.getOperatorSnapshot().replay.gateClosed, false);
  assert.deepEqual(ordered, ["legacy-late"]);
  monitor.close();
  dedupe.destroy();
}

async function verifyLateDuplicateIsAcknowledged() {
  let now = 2_000_000n;
  const decisions = [];
  const ordered = [];
  const dedupe = new DedupeGateway({ nowProvider: () => now });
  const monitor = new TransportMonitorAdapter(
    {
      deliverToDedupe(event) {
        const result = dedupe.filterWithResult(event);
        decisions.push(result);
        if (result.accepted) ordered.push(event.id);
      },
      deliverToOrder() {
        assert.fail("Duplicate recovery must not bypass dedupe");
      },
    },
    { now: () => now },
  );
  monitor.updateComponentHealth("causal-order", { state: "offline" });
  const event = createEvent("late-duplicate", ++now);
  await monitor.ingest(event);
  await monitor.ingest(event);
  monitor.updateComponentHealth("causal-order", { state: "online" });
  for (let index = 0; index < 2; index += 1) {
    monitor.observeHeartbeat("dedupe", ++now);
    monitor.observeHeartbeat("causal-order", ++now);
  }
  for (let pass = 0; pass < 4; pass += 1) {
    await monitor.reconcileRecovery(10);
    if (monitor.getSnapshot().reservoir.totalPendingRows === 0) break;
  }
  assert.equal(monitor.getSnapshot().reservoir.totalPendingRows, 0);
  assert.equal(decisions.length, 2);
  assert.equal(decisions.filter((entry) => entry.accepted).length, 1);
  assert.equal(decisions.filter((entry) => entry.reason === "duplicate").length, 1);
  assert.deepEqual(ordered, ["late-duplicate"]);
  monitor.close();
  dedupe.destroy();
}

function runRuntime(args, mode) {
  return spawnSync(process.execPath, [runtimePath, ...args], {
    cwd: repoRoot,
    encoding: "utf8",
    timeout: 10_000,
    env: {
      ...process.env,
      CAUSAL_ORDER_TESTING_SHUTDOWN_CASE: mode,
    },
  });
}

async function readSummary(outputDir) {
  const entries = await readdir(outputDir, { withFileTypes: true });
  const run = entries.find((entry) => entry.isDirectory());
  assert.ok(run, `No run directory found under ${outputDir}`);
  const runDir = resolve(outputDir, run.name);
  return {
    runDir,
    summary: JSON.parse(await readFile(resolve(runDir, "summary.json"), "utf8")),
  };
}

function assertOrderedSubsequence(actual, expected) {
  let cursor = -1;
  for (const item of expected) {
    cursor = actual.indexOf(item, cursor + 1);
    assert.notEqual(
      cursor,
      -1,
      `Missing or out-of-order ${item}: ${JSON.stringify(actual)}`,
    );
  }
}

function total(bucket) {
  return Object.values(bucket ?? {}).reduce(
    (sum, value) => sum + Number(value),
    0,
  );
}

function formatFailure(result) {
  return `status=${String(result.status)} error=${String(result.error)}\nstdout:\n${result.stdout ?? ""}\nstderr:\n${result.stderr ?? ""}`;
}

function createEvent(id, now) {
  return {
    id,
    nodeId: "shutdown-contract-node",
    clock: {
      physicalTimeMs: now,
      logicalCounter: 0,
      nodeId: "shutdown-contract-node",
    },
    sequence: now,
    payload: {},
  };
}
