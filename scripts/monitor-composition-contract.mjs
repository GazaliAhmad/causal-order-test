import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const runtimePath = resolve(repoRoot, ".build/src/adapter-runtime.js");
const adapterPath = resolve(
  repoRoot,
  "scripts/fixtures/scenario-harness-adapter.mjs",
);
const root = await mkdtemp(resolve(tmpdir(), "monitor-composition-contract-"));

const cases = [
  {
    id: "monitor-transport-outage-burst",
    verdict: "pass",
    routing: null,
    offline: ["transport"],
    nodeFaults: true,
  },
  {
    id: "monitor-transport-dedupe-outage",
    verdict: "pass_with_expected_degradation",
    routing: "dedupe_bypass_throttled",
    offline: ["transport", "dedupe"],
  },
  {
    id: "monitor-transport-order-outage",
    verdict: "pass",
    routing: "order_buffer_only",
    offline: ["transport", "causal-order"],
  },
  {
    id: "monitor-transport-dedupe-order-outage",
    verdict: "pass",
    routing: "full_outage_buffer",
    offline: ["transport", "dedupe", "causal-order"],
  },
];

try {
  for (const testCase of cases) {
    const outputDir = resolve(root, testCase.id);
    const runtimeArgs = [
      runtimePath,
      "--adapter",
      adapterPath,
      "--adapter-max-in-flight-sends-per-peer",
      "4096",
      "--monitor",
      "--monitor-scenario",
      testCase.id,
      "--duration",
      "4m",
      "--steady-for",
      "10s",
      "--time-scale",
      "120",
      "--report-every",
      "10s",
      "--events-per-second",
      "8",
      "--node-ids",
      "edge-a,edge-b,edge-c",
      "--output-dir",
      outputDir,
      "--run-name",
      testCase.id,
    ];
    if (testCase.nodeFaults) {
      runtimeArgs.push(
        "--jitter-nodes",
        "edge-a",
        "--dark-nodes",
        "edge-b",
        "--dark-start-after",
        "30s",
        "--dark-duration",
        "30s",
        "--dark-interval",
        "2m",
      );
    }
    const result = spawnSync(process.execPath, runtimeArgs, {
      cwd: repoRoot,
      encoding: "utf8",
    });
    assert.equal(
      result.status,
      0,
      `${testCase.id} runtime failed: ${result.error ?? ""}\n${result.stdout ?? ""}\n${result.stderr ?? ""}`,
    );

    const [runFolder] = await readdir(outputDir);
    const summary = JSON.parse(
      await readFile(resolve(outputDir, runFolder, "summary.json"), "utf8"),
    );
    const runConfig = JSON.parse(
      await readFile(resolve(outputDir, runFolder, "run-config.json"), "utf8"),
    );
    assert.equal(summary.outcome.status, "completed", testCase.id);
    assert.equal(summary.outcome.verdict, testCase.verdict, testCase.id);
    assert.equal(summary.monitor.scenarioTransportOutages, 1, testCase.id);
    assert.equal(
      summary.config.adapterOptions.maxInFlightSendsPerPeer,
      4096,
      testCase.id,
    );
    assert.equal(
      runConfig.adapterOptions.maxInFlightSendsPerPeer,
      4096,
      testCase.id,
    );
    assert.ok(
      Number(summary.transport.peerStatesByStatus.disconnected ?? 0) > 0,
      `${testCase.id} must observe a peer disconnect`,
    );
    if (testCase.routing) {
      assert.ok(
        Number(summary.monitor.routingModes[testCase.routing] ?? 0) > 0,
        `${testCase.id} must observe ${testCase.routing}`,
      );
    }
    assert.equal(summary.monitor.analysis.endedDrained, true, testCase.id);
    if (testCase.nodeFaults) {
      assert.ok(
        Number(summary.simulation.jitterExtraDelaysApplied ?? 0) > 0,
        `${testCase.id} must exercise configured node jitter`,
      );
      assert.ok(
        Number(summary.simulation.darkWindowsEntered ?? 0) > 0,
        `${testCase.id} must exercise a configured node dark window`,
      );
      assert.ok(
        Number(summary.simulation.reconnects ?? 0) > 0,
        `${testCase.id} must reconnect the configured dark node`,
      );
    }

    const heartbeatRows = (
      await readFile(
        resolve(outputDir, runFolder, "monitor-heartbeats.ndjson"),
        "utf8",
      )
    )
      .trim()
      .split(/\r?\n/)
      .map((line) => JSON.parse(line));
    assert.ok(
      heartbeatRows.some((row) => {
        const components = row.monitor?.components ?? {};
        return ["transport", "dedupe", "causal-order"].every((component) => {
          const expectedState = testCase.offline.includes(component)
            ? "offline"
            : "online";
          return components[component]?.state === expectedState;
        });
      }),
      `${testCase.id} must capture the intended overlapping component states`,
    );
  }

  process.stdout.write("Monitor composition contract passed.\n");
} finally {
  await rm(root, { recursive: true, force: true });
}
