import assert from "node:assert/strict";
import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const runtimePath = resolve(repoRoot, ".build/src/adapter-runtime.js");
const adapterPath = resolve(repoRoot, "scripts/fixtures/fault-harness-adapter.mjs");
const pipelinePath = resolve(repoRoot, "scripts/fixtures/fault-pipeline.mjs");
const root = await mkdtemp(
  resolve(tmpdir(), "causal-order-testing-runtime-failures-"),
);

try {
  await runCase("start-reject", { status: "failed", phase: "running" });
  await runCase("send-reject", {
    status: "failed",
    phase: "ingress_stopping",
  });
  await runCase("stop-reject", {
    status: "failed",
    phase: "transport_stopping",
    boundary: "unsafe",
  });
  await runCase("stop-timeout", {
    status: "failed",
    phase: "transport_stopping",
    boundary: "unsafe",
    maximumWallMs: 4_000,
  });
  await runCase("monitor-ingest-reject", {
    status: "failed",
    phase: "monitor_operations_draining",
    monitor: true,
  });
  await runCase("ordering-reject", {
    status: "failed",
    phase: "order_draining",
    pipeline: true,
  });
  await runCase("sigterm-terminal-recovery", {
    status: "interrupted",
    phase: null,
    boundary: "closed",
    monitor: true,
    signal: "SIGTERM",
  });
  await runCase("sigint", {
    status: "interrupted",
    phase: null,
    boundary: "closed",
    signal: "SIGINT",
  });
  process.stdout.write("Adapter runtime failure contract passed.\n");
} finally {
  await rm(root, { recursive: true, force: true });
}

async function runCase(mode, expected) {
  const outputDir = resolve(root, mode);
  const startedAt = Date.now();
  const result = spawnSync(
    process.execPath,
    [
      runtimePath,
      "--adapter",
      adapterPath,
      ...(expected.pipeline || expected.monitor
        ? ["--pipeline", pipelinePath]
        : []),
      "--duration",
      mode === "sigint" ? "10m" : "30s",
      "--time-scale",
      "60",
      "--events-per-second",
      "10",
      "--report-every",
      "30s",
      "--max-tail-drain",
      "1ms",
      "--output-dir",
      outputDir,
      "--run-name",
      mode,
      "--profile",
      expected.monitor
        ? "monitor-order-outage"
        : "expected-production-3way-mesh",
      ...(expected.monitor
        ? ["--monitor", "--monitor-scenario", "monitor-order-outage"]
        : []),
    ],
    {
      cwd: repoRoot,
      encoding: "utf8",
      timeout: 6_000,
      env: {
        ...process.env,
        CAUSAL_ORDER_TESTING_FAULT_MODE: mode,
      },
    },
  );
  const elapsedMs = Date.now() - startedAt;
  assert.notEqual(result.status, 0, `${mode} unexpectedly exited zero`);
  assert.equal(result.error, undefined, `${mode} spawn failed: ${String(result.error)}`);
  if (expected.maximumWallMs) {
    assert.ok(
      elapsedMs < expected.maximumWallMs,
      `${mode} exceeded ${expected.maximumWallMs}ms: ${elapsedMs}ms`,
    );
  }

  const entries = await readdir(outputDir, { withFileTypes: true });
  const runDir = entries.find((entry) => entry.isDirectory());
  assert.ok(runDir, `${mode} did not produce a run directory`);
  const summary = JSON.parse(
    await readFile(resolve(outputDir, runDir.name, "summary.json"), "utf8"),
  );
  assert.equal(summary.outcome.status, expected.status);
  assert.equal(summary.outcome.verdict, "invalid_run");
  assert.equal(summary.shutdown.resourcesClosed, true);
  assert.equal(summary.shutdown.verdictDerived, true);
  assert.equal(summary.shutdown.transportCallbackBoundary, expected.boundary ?? "closed");
  assert.equal(
    summary.shutdown.primaryFailurePhase,
    expected.phase,
    `${mode} primary phase mismatch`,
  );
  if (expected.status === "interrupted") {
    assert.equal(summary.shutdown.interruptionRequested, true);
    assert.equal(summary.shutdown.interruptionSignal, expected.signal);
    assert.equal(summary.shutdown.primaryFailure, null);
    assert.equal(summary.shutdown.phase, "resources_closed");
  } else {
    assert.ok(summary.shutdown.primaryFailure);
    assert.equal(summary.outcome.failure.phase, expected.phase);
  }
  if (mode === "stop-reject" || mode === "stop-timeout") {
    assert.equal(summary.shutdown.cleanup.transportStopped, false);
    assert.ok(summary.shutdown.errors.length >= 1);
  }
}
