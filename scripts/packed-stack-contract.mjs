import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const packageManifest = JSON.parse(
  await readFile(resolve(repoRoot, "package.json"), "utf8"),
);
const temporaryRoot = await mkdtemp(
  join(tmpdir(), "causal-order-testing-packed-stack-"),
);

try {
  const packResult = runNpm([
    "pack",
    "--json",
    "--pack-destination",
    temporaryRoot,
  ], repoRoot);
  const packRecords = JSON.parse(packResult.stdout);
  const packRecord = Array.isArray(packRecords)
    ? packRecords[0]
    : packRecords["@causal-order/testing"] ?? Object.values(packRecords)[0];
  const fileName = packRecord?.filename;
  assert.equal(typeof fileName, "string", "npm pack did not report a tarball name");
  const tarballPath = join(temporaryRoot, fileName);

  await writeFile(
    join(temporaryRoot, "package.json"),
    `${JSON.stringify({ private: true, type: "module" }, null, 2)}\n`,
    "utf8",
  );
  await writeFile(
    join(temporaryRoot, "consumer.mjs"),
    consumerSource(),
    "utf8",
  );

  runNpm(
    [
      "install",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      tarballPath,
      "causal-order@1.0.0",
      "@causal-order/dedupe@1.2.0",
      "@causal-order/monitor@0.6.0",
      "@causal-order/transport@0.2.0",
    ],
    temporaryRoot,
  );

  const installedManifest = JSON.parse(
    await readFile(
      join(
        temporaryRoot,
        "node_modules",
        "@causal-order",
        "testing",
        "package.json",
      ),
      "utf8",
    ),
  );
  assert.equal(installedManifest.version, packageManifest.version);
  assert.deepEqual(installedManifest.engines, { node: ">=22.13.0" });

  run(process.execPath, [join(temporaryRoot, "consumer.mjs")], temporaryRoot);
  await runPackedShutdownContract(temporaryRoot);
  process.stdout.write(
    `Packed stack contract passed for ${fileName} on ${process.version}.\n`,
  );
} finally {
  await rm(temporaryRoot, {
    recursive: true,
    force: true,
    maxRetries: 5,
    retryDelay: 100,
  });
}

function run(command, args, cwd, options = {}) {
  const result = spawnSync(command, args, {
    cwd,
    encoding: "utf8",
    shell: false,
    env: options.env ?? process.env,
    timeout: options.timeout,
  });
  if (result.status !== 0) {
    throw new Error(
      `${command} ${args.join(" ")} failed with status ${String(result.status)}${result.error ? `: ${String(result.error)}` : ""}\nstdout:\n${result.stdout ?? ""}\nstderr:\n${result.stderr ?? ""}`,
    );
  }
  return result;
}

async function runPackedShutdownContract(consumerRoot) {
  const adapterPath = join(consumerRoot, "delayed-stop-adapter.mjs");
  const pipelinePath = join(consumerRoot, "delayed-stop-pipeline.mjs");
  await writeFile(
    adapterPath,
    await readFile(
      join(repoRoot, "scripts", "fixtures", "delayed-stop-adapter.mjs"),
      "utf8",
    ),
    "utf8",
  );
  await writeFile(
    pipelinePath,
    await readFile(
      join(repoRoot, "scripts", "fixtures", "delayed-stop-pipeline.mjs"),
      "utf8",
    ),
    "utf8",
  );
  const outputDir = join(consumerRoot, "packed-shutdown-runs");
  const runtimePath = join(
    consumerRoot,
    "node_modules",
    "@causal-order",
    "testing",
    "bin",
    "causal-order-testing-adapter-runtime.js",
  );
  run(
    process.execPath,
    [
      runtimePath,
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
      "packed-late-unique",
    ],
    consumerRoot,
    {
      timeout: 10_000,
      env: {
        ...process.env,
        CAUSAL_ORDER_TESTING_SHUTDOWN_CASE: "late-unique",
      },
    },
  );
  const entries = await readdir(outputDir, { withFileTypes: true });
  const runEntry = entries.find((entry) => entry.isDirectory());
  assert.ok(runEntry, "Packed shutdown contract did not create a run directory");
  const runDir = join(outputDir, runEntry.name);
  const summary = JSON.parse(
    await readFile(join(runDir, "summary.json"), "utf8"),
  );
  assert.equal(summary.outcome.verdict, "pass");
  assert.equal(summary.simulation.sent, summary.transport.receivedEvents);
  assert.equal(summary.stream.orderedEvents, summary.simulation.generated);
  assert.equal(summary.monitor.pendingRows, 0);
  assert.equal(summary.monitor.operationTracker.pendingOperations, 0);
  assert.equal(summary.monitor.lifecycleSnapshot.queueDepth, 0);
  assert.equal(summary.monitor.lifecycleFlush.status, "drained");
  assert.equal(summary.shutdown.phase, "resources_closed");
}

function runNpm(args, cwd) {
  if (process.platform === "win32") {
    return run(process.env.ComSpec ?? "C:\\Windows\\System32\\cmd.exe", [
      "/d",
      "/s",
      "/c",
      "npm",
      ...args,
    ], cwd);
  }
  return run("npm", args, cwd);
}

function consumerSource() {
  return `
import assert from "node:assert/strict";
import {
  buildConfig,
  resolveMonitorScenarioId,
} from "@causal-order/testing";
import * as transportSurface from "@causal-order/testing/transport";
import * as dedupeSurface from "@causal-order/testing/dedupe";
import * as orderSurface from "@causal-order/testing/order";
import harnessPipeline from "@causal-order/testing/providers/default";

assert.equal(typeof buildConfig, "function");
assert.equal(typeof transportSurface, "object");
assert.equal(typeof dedupeSurface, "object");
assert.equal(typeof orderSurface, "object");
assert.equal(typeof harnessPipeline.createDedupeAdapter, "function");
assert.equal(
  resolveMonitorScenarioId("monitor-recovery-through-dedupe"),
  "monitor-order-outage",
);
assert.equal(
  resolveMonitorScenarioId("monitor-dedupe-bypass"),
  "monitor-dedupe-outage",
);

const config = buildConfig([
  "--duration",
  "1m",
  "--monitor",
  "--monitor-scenario",
  "monitor-recovery-through-dedupe",
]);
assert.equal(config.monitorConfig.scenarioId, "monitor-order-outage");

const dedupe = harnessPipeline.createDedupeAdapter({
  config: { preset: "standard" },
  nowProvider: () => 1n,
});
assert.equal(typeof dedupe.filterWithResult, "function");
const decision = dedupe.filterWithResult({
  id: "packed-consumer-event",
  nodeId: "packed-consumer",
  clock: { physicalTimeMs: 1n },
  payload: {},
});
assert.equal(decision.accepted, true);
assert.equal(decision.reason, "accepted");
assert.equal(decision.identitySource, "id");
dedupe.destroy();
`;
}
