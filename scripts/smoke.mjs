import { mkdtemp, readdir, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

import {
  resolveMonitorScenario,
  resolveMonitorScenarioId,
} from "../.build/src/monitor-scenarios.js";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const buildDir = resolve(repoRoot, ".build", "src");

function runNodeScript(scriptName, args = []) {
  const scriptPath = resolve(buildDir, scriptName);
  const result = spawnSync(process.execPath, [scriptPath, ...args], {
    cwd: repoRoot,
    encoding: "utf8",
  });

  if (result.status !== 0) {
    const stderr = result.stderr?.trim() ?? "";
    const stdout = result.stdout?.trim() ?? "";
    throw new Error(
      `Smoke command failed: node ${scriptName} ${args.join(" ")}\nstdout:\n${stdout}\nstderr:\n${stderr}`,
    );
  }

  return result.stdout ?? "";
}

function runNodeScriptExpectFailure(scriptName, args = []) {
  const scriptPath = resolve(buildDir, scriptName);
  const result = spawnSync(process.execPath, [scriptPath, ...args], {
    cwd: repoRoot,
    encoding: "utf8",
  });

  if (result.status === 0) {
    throw new Error(
      `Expected command to fail contract validation: node ${scriptName} ${args.join(" ")}`,
    );
  }
}

async function main() {
  assertMonitorScenarioCatalog();
  const smokeRoot = await mkdtemp(join(tmpdir(), "causal-order-testing-smoke-"));

  try {
    const helpTargets = [
      "deployment-runtime.js",
      "deployment-runtime-rejoin.js",
      "adapter-runtime.js",
      "summarize-run.js",
      "compare-runs.js",
      "duplicate-leak-summary.js",
    ];

    for (const target of helpTargets) {
      const output = runNodeScript(target, ["--help"]);
      if (!output.toLowerCase().includes("usage")) {
        throw new Error(`Expected help output from ${target} to include \"usage\".`);
      }
    }

    runNodeScript("deployment-runtime.js", [
      "--duration",
      "15s",
      "--time-scale",
      "10",
      "--report-every",
      "5s",
      "--output-dir",
      smokeRoot,
      "--run-name",
      "smoke",
      "--profile",
      "expected-production-3way-mesh",
    ]);

    runNodeScript("adapter-runtime.js", [
      "--adapter",
      resolve(buildDir, "smoke-loopback-adapter.js"),
      "--duration",
      "15s",
      "--time-scale",
      "10",
      "--report-every",
      "5s",
      "--output-dir",
      smokeRoot,
      "--run-name",
      "adapter-smoke",
      "--profile",
      "expected-production-3way-mesh",
    ]);

    runNodeScript("adapter-runtime.js", [
      "--adapter",
      resolve(buildDir, "smoke-loopback-adapter.js"),
      "--duration",
      "5m",
      "--time-scale",
      "120",
      "--report-every",
      "30s",
      "--output-dir",
      smokeRoot,
      "--run-name",
      "monitor-order-outage-smoke",
      "--profile",
      "monitor-order-outage",
      "--monitor",
      "--monitor-scenario",
      "monitor-order-outage",
    ]);

    runNodeScriptExpectFailure("adapter-runtime.js", [
      "--adapter",
      resolve(buildDir, "smoke-loopback-adapter.js"),
      "--duration",
      "1m",
      "--time-scale",
      "30",
      "--report-every",
      "15s",
      "--output-dir",
      smokeRoot,
      "--run-name",
      "monitor-contract-failure",
      "--profile",
      "monitor-order-outage",
      "--monitor",
      "--monitor-scenario",
      "monitor-order-outage",
    ]);

    const runFolders = await readdir(smokeRoot, { withFileTypes: true });
    const adapterRun = runFolders
      .filter((entry) => entry.isDirectory() && entry.name.includes("adapter-smoke"))
      .map((entry) => resolve(smokeRoot, entry.name))
      .sort()
      .at(-1);
    if (!adapterRun) {
      throw new Error("Adapter smoke runtime did not produce a run directory.");
    }

    const summaryPath = resolve(adapterRun, "summary.json");
    const summary = JSON.parse(await readFile(summaryPath, "utf8"));

    if (!summary?.outcome?.status) {
      throw new Error("Adapter smoke runtime produced a summary without outcome.status.");
    }
    if (Number(summary?.simulation?.generated ?? 0) === 0) {
      throw new Error("Adapter smoke runtime did not generate any events.");
    }
    if (
      Number(summary?.dedupeDecisions?.byReason?.legacy_boolean_result ?? 0) !== 0
    ) {
      throw new Error("Default provider unexpectedly used the legacy dedupe result path.");
    }
    const structuredDecisionTotal = Object.values(
      summary?.dedupeDecisions?.byReason ?? {},
    ).reduce((total, value) => total + Number(value), 0);
    if (structuredDecisionTotal === 0) {
      throw new Error("Adapter smoke runtime did not record structured dedupe decisions.");
    }

    const monitorRun = runFolders
      .filter(
        (entry) =>
          entry.isDirectory() && entry.name.includes("monitor-order-outage-smoke"),
      )
      .map((entry) => resolve(smokeRoot, entry.name))
      .sort()
      .at(-1);
    if (!monitorRun) {
      throw new Error("Monitor-aware smoke runtime did not produce a run directory.");
    }
    const monitorSummary = JSON.parse(
      await readFile(resolve(monitorRun, "summary.json"), "utf8"),
    );
    if (monitorSummary?.outcome?.verdict !== "pass") {
      throw new Error(
        `Monitor-aware smoke verdict was ${monitorSummary?.outcome?.verdict ?? "missing"}: ${JSON.stringify(monitorSummary?.outcome?.verdictReasons ?? [])}`,
      );
    }
    if (
      monitorSummary?.monitor?.operatorSnapshot?.schema !==
      "causal-order-monitor/operator-snapshot"
    ) {
      throw new Error("Monitor-aware smoke did not capture operator snapshot v1.");
    }
    if (
      monitorSummary?.monitor?.capacitySnapshot?.schema !==
      "causal-order-monitor/capacity-snapshot"
    ) {
      throw new Error("Monitor-aware smoke did not capture capacity snapshot v1.");
    }
    if (
      monitorSummary?.monitor?.lifecycleSnapshot?.schema !==
      "causal-order-monitor/lifecycle-snapshot"
    ) {
      throw new Error("Monitor-aware smoke did not capture lifecycle snapshot v1.");
    }
    if (monitorSummary?.monitor?.lifecycleFlush?.status !== "drained") {
      throw new Error(
        `Monitor-aware smoke lifecycle flush was ${monitorSummary?.monitor?.lifecycleFlush?.status ?? "missing"}.`,
      );
    }
    if (monitorSummary?.monitor?.replayRetention?.status !== "satisfied") {
      throw new Error(
        `Monitor-aware smoke replay retention was ${monitorSummary?.monitor?.replayRetention?.status ?? "missing"}.`,
      );
    }
    if (
      Number(monitorSummary.monitor.replayRetention.activeWindowSeconds) <
      Number(monitorSummary.monitor.replayRetention.requiredWindowSeconds)
    ) {
      throw new Error("Monitor-aware smoke activated insufficient replay retention.");
    }

    const failedContractRun = runFolders
      .filter(
        (entry) =>
          entry.isDirectory() && entry.name.includes("monitor-contract-failure"),
      )
      .map((entry) => resolve(smokeRoot, entry.name))
      .sort()
      .at(-1);
    if (!failedContractRun) {
      throw new Error("Expected contract-failure runtime did not produce a run directory.");
    }
    const failedContractSummary = JSON.parse(
      await readFile(resolve(failedContractRun, "summary.json"), "utf8"),
    );
    if (failedContractSummary?.outcome?.verdict !== "fail_contract") {
      throw new Error(
        `Expected fail_contract verdict, received ${failedContractSummary?.outcome?.verdict ?? "missing"}`,
      );
    }
    if (
      !failedContractSummary.outcome.verdictReasons.some((reason) =>
        reason.includes("replay through dedupe"),
      )
    ) {
      throw new Error("Expected failed contract to report missing replay through dedupe.");
    }

    const reportOutput = runNodeScript("summarize-run.js", [adapterRun]);
    if (!reportOutput.includes("Verdict:")) {
      throw new Error('Expected summarize-run output to include "Verdict:".');
    }

    const leakOutput = runNodeScript("duplicate-leak-summary.js", [adapterRun]);
    if (!leakOutput.includes("Run:")) {
      throw new Error('Expected duplicate-leak-summary output to include "Run:".');
    }

    process.stdout.write(`Smoke test passed for ${adapterRun}\n`);
  } finally {
    await rm(smokeRoot, { recursive: true, force: true });
  }
}

function assertMonitorScenarioCatalog() {
  const cases = [
    ["monitor-dedupe-outage", "monitor-dedupe-outage", "dedupe_bypass"],
    ["monitor-dedupe-bypass", "monitor-dedupe-outage", "dedupe_bypass"],
    ["monitor-order-outage", "monitor-order-outage", "order_outage"],
    [
      "monitor-transport-dedupe-outage",
      "monitor-transport-dedupe-outage",
      "transport_dedupe_outage",
    ],
    [
      "monitor-transport-order-outage",
      "monitor-transport-order-outage",
      "transport_order_outage",
    ],
    [
      "monitor-transport-dedupe-order-outage",
      "monitor-transport-dedupe-order-outage",
      "transport_dedupe_order_outage",
    ],
    [
      "monitor-all-outages",
      "monitor-transport-dedupe-order-outage",
      "transport_dedupe_order_outage",
    ],
    [
      "monitor-recovery-through-dedupe",
      "monitor-order-outage",
      "order_outage",
    ],
  ];

  for (const [input, expectedId, expectedKind] of cases) {
    const scenario = resolveMonitorScenario(input);
    if (scenario?.id !== expectedId || scenario.kind !== expectedKind) {
      throw new Error(
        `Unexpected monitor scenario mapping for ${input}: ${JSON.stringify(scenario)}`,
      );
    }
    if (resolveMonitorScenarioId(input) !== expectedId) {
      throw new Error(`Unexpected canonical monitor scenario ID for ${input}.`);
    }
  }

  try {
    resolveMonitorScenario("unsupported-monitor-scenario");
    throw new Error("Expected an unsupported monitor scenario to be rejected.");
  } catch (error) {
    if (!String(error).includes("Unsupported monitor scenario")) {
      throw error;
    }
  }
}

main().catch((error) => {
  process.stderr.write(`${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  process.exitCode = 1;
});
