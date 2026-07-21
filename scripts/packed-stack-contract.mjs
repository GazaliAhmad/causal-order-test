import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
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
  const fileName = packRecords[0]?.filename;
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
      "@causal-order/monitor@0.5.0",
      "@causal-order/transport@0.1.3",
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
  assert.equal(installedManifest.version, "0.3.0");
  assert.deepEqual(installedManifest.engines, { node: ">=22.13.0" });

  run(process.execPath, [join(temporaryRoot, "consumer.mjs")], temporaryRoot);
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

function run(command, args, cwd) {
  const result = spawnSync(command, args, {
    cwd,
    encoding: "utf8",
    shell: false,
  });
  if (result.status !== 0) {
    throw new Error(
      `${command} ${args.join(" ")} failed with status ${String(result.status)}${result.error ? `: ${String(result.error)}` : ""}\nstdout:\n${result.stdout ?? ""}\nstderr:\n${result.stderr ?? ""}`,
    );
  }
  return result;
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
