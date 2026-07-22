import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, resolve } from "node:path";
import { pathToFileURL } from "node:url";

const outputPath = resolve(
  process.argv[2] ?? ".local/transport-stop-diagnostic.json",
);
const adapterEntry = process.argv[3];
const manifestPath = process.argv[4];
const adapterModule = await importAdapter(adapterEntry);
const { createHarnessAdapter } = adapterModule;
if (typeof createHarnessAdapter !== "function") {
  throw new TypeError("transport adapter does not export createHarnessAdapter()");
}
const transportVersion = manifestPath
  ? JSON.parse(await readFile(resolve(manifestPath), "utf8")).version
  : "unverified-local-install";
const results = [];

for (let iteration = 1; iteration <= 3; iteration += 1) {
  results.push(await runIteration(iteration, 5_000));
}

const totalMissing = results.reduce(
  (sum, result) => sum + result.missingAtStopResolution,
  0,
);
const evidence = {
  recordedAt: new Date().toISOString(),
  node: process.version,
  platform: `${process.platform}-${process.arch}`,
  transportVersion,
  adapterEntry: adapterEntry ?? "@causal-order/transport/testing",
  manifestPath: manifestPath ? resolve(manifestPath) : null,
  contract: {
    required: "every resolved send callback is delivered before stop resolves",
    publishedImplementation: [
      "send() returns after WebSocket client.send() without awaiting receiver delivery",
      "stop() sets stopping=true before closing clients",
      "transport event callbacks return early while stopping=true",
    ],
  },
  results,
  totalMissing,
  verdict: totalMissing === 0 ? "pass" : "fail_transport_stop_barrier",
  classification:
    totalMissing === 0
      ? "No callback gap observed"
      : "Callbacks were outstanding when stop started and none surfaced during or after stop",
};

await mkdir(dirname(outputPath), { recursive: true });
await writeFile(outputPath, `${JSON.stringify(evidence, null, 2)}\n`, "utf8");
process.stdout.write(`${JSON.stringify(evidence)}\n`);
if (totalMissing > 0) {
  process.exitCode = 1;
}

async function runIteration(iteration, transmissionCount) {
  const nodeId = `transport-stop-${iteration}`;
  const adapter = await createHarnessAdapter({ nodeIds: [nodeId] });
  let phase = "starting";
  const callbacks = {
    running: 0,
    stopping: 0,
    stopped: 0,
  };
  adapter.onEvent(() => {
    callbacks[phase] = (callbacks[phase] ?? 0) + 1;
  });
  await adapter.start();
  phase = "running";

  const sends = [];
  for (let index = 1; index <= transmissionCount; index += 1) {
    sends.push(adapter.send(createEvent(nodeId, index)));
  }
  await Promise.all(sends);
  const callbacksAtStopStart = total(callbacks);
  phase = "stopping";
  await adapter.stop();
  const callbacksAtStopResolution = total(callbacks);
  phase = "stopped";
  await new Promise((resolveImmediate) => setImmediate(resolveImmediate));
  const callbacksAfterStopTurn = total(callbacks);

  return {
    iteration,
    transmissionsStarted: transmissionCount,
    sendsResolved: transmissionCount,
    callbacksAtStopStart,
    callbacksDuringStop:
      callbacksAtStopResolution - callbacksAtStopStart,
    callbacksAfterStop:
      callbacksAfterStopTurn - callbacksAtStopResolution,
    callbacksAtStopResolution,
    callbacksAfterStopTurn,
    missingAtStopStart: transmissionCount - callbacksAtStopStart,
    missingAtStopResolution: transmissionCount - callbacksAtStopResolution,
    phaseCounts: callbacks,
  };
}

function createEvent(nodeId, index) {
  const now = BigInt(index);
  return {
    id: `${nodeId}-${index}`,
    nodeId,
    sequence: now,
    clock: {
      physicalTimeMs: now,
      logicalCounter: 0,
      nodeId,
    },
    payload: {},
  };
}

function total(bucket) {
  return Object.values(bucket).reduce((sum, value) => sum + value, 0);
}

async function importAdapter(entry) {
  if (!entry) {
    return import("@causal-order/transport/testing");
  }
  const specifier = isAbsolute(entry)
    ? pathToFileURL(entry).href
    : entry.startsWith(".")
      ? pathToFileURL(resolve(entry)).href
      : entry;
  return import(specifier);
}
