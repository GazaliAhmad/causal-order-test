import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { DedupeGateway } from "@causal-order/dedupe";
import {
  MonitorCapacityRefusedError,
  TransportMonitorAdapter,
} from "@causal-order/monitor";

const root = await mkdtemp(join(tmpdir(), "causal-order-testing-stack-contract-"));

try {
  await testNormalFlowAndLifecycle();
  await testLifecycleFailureIsolation();
  await testCapacityRefusal();
  await testFileBackedRestartAndReplay();
  process.stdout.write("Installed stack contract passed.\n");
} finally {
  try {
    await rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  } catch (error) {
    process.stderr.write(`Temporary stack-contract cleanup failed: ${String(error)}\n`);
  }
}

async function testNormalFlowAndLifecycle() {
  let now = 1_000_000n;
  const dedupe = new DedupeGateway({ nowProvider: () => now });
  const ordered = [];
  const decisions = [];
  const acceptedLifecycle = [];
  let releaseSlowListener;
  const slowListener = new Promise((resolve) => {
    releaseSlowListener = resolve;
  });

  const monitor = new TransportMonitorAdapter(
    {
      deliverToDedupe(event) {
        const decision = dedupe.filterWithResult(event);
        decisions.push(decision);
        if (decision.accepted) ordered.push(event.id);
      },
      deliverToOrder() {
        assert.fail("Healthy flow must not bypass dedupe.");
      },
    },
    {
      now: () => now,
      reservoir: {
        databasePath: join(root, "normal.sqlite"),
      },
      lifecycle: {
        queueCapacity: 1,
        shutdownFlushTimeoutMs: 1_000n,
      },
    },
  );

  const unsubscribeAccepted = monitor.lifecycle.subscribe(
    "ingressAccepted",
    (event) => {
      acceptedLifecycle.push(event);
    },
  );
  const unsubscribeSlow = monitor.lifecycle.subscribe(
    "ingressAttempted",
    async () => slowListener,
  );
  for (let index = 0; index < 3; index += 1) {
    now += 1n;
    const result = await monitor.ingest(createEvent(`normal-${index}`, now));
    assert.equal(result.admission.accepted, true);
    assert.equal(result.admission.httpStatus, 202);
    assert.equal(result.forwardedTo, "dedupe");
  }

  assert.deepEqual(ordered, ["normal-0", "normal-1", "normal-2"]);
  assert.equal(decisions.length, 3);
  assert.ok(decisions.every((entry) => entry.reason === "accepted"));
  assert.ok(decisions.every((entry) => entry.identitySource === "id"));

  const operator = monitor.getOperatorSnapshot();
  assert.equal(operator.schema, "causal-order-monitor/operator-snapshot");
  assert.equal(operator.version, 1);
  assert.doesNotThrow(() => JSON.stringify(operator));

  const capacity = monitor.capacity.getSnapshot();
  assert.equal(capacity.schema, "causal-order-monitor/capacity-snapshot");
  assert.equal(capacity.version, 1);
  assert.doesNotThrow(() => JSON.stringify(capacity));

  releaseSlowListener();
  const flush = await monitor.lifecycle.flush(1_000n);
  assert.equal(flush.status, "drained");

  const lifecycle = monitor.lifecycle.getSnapshot();
  assert.equal(lifecycle.schema, "causal-order-monitor/lifecycle-snapshot");
  assert.equal(lifecycle.version, 1);
  assert.ok(lifecycle.droppedTotal > 0, "Expected bounded lifecycle overflow evidence.");

  unsubscribeAccepted();
  unsubscribeAccepted();
  unsubscribeSlow();
  monitor.close();
  monitor.close();
  dedupe.destroy();
}

async function testLifecycleFailureIsolation() {
  let now = 1_500_000n;
  const acceptedLifecycle = [];
  const dedupe = new DedupeGateway({ nowProvider: () => now });
  const monitor = new TransportMonitorAdapter(
    {
      deliverToDedupe(event) {
        dedupe.filterWithResult(event);
      },
      deliverToOrder() {
        assert.fail("Healthy flow must not bypass dedupe.");
      },
    },
    {
      now: () => now,
      reservoir: { databasePath: join(root, "lifecycle.sqlite") },
      lifecycle: { queueCapacity: 32, shutdownFlushTimeoutMs: 1_000n },
    },
  );
  monitor.lifecycle.subscribe("ingressAccepted", (event) => {
    acceptedLifecycle.push(event);
  });
  monitor.lifecycle.subscribe("deliveryAcknowledged", () => {
    throw new Error("intentional lifecycle listener failure");
  });

  const result = await monitor.ingest(createEvent("listener-isolation", ++now));
  assert.equal(result.forwardedTo, "dedupe");
  assert.equal((await monitor.lifecycle.flush(1_000n)).status, "drained");
  const lifecycle = monitor.lifecycle.getSnapshot();
  assert.ok(
    lifecycle.listenerFailureTotal > 0,
    "Expected lifecycle listener failure isolation evidence.",
  );
  assert.equal(acceptedLifecycle.length, 1);
  assert.ok(
    !JSON.stringify(acceptedLifecycle[0]).includes("sensitive-payload-marker"),
    "Lifecycle evidence must exclude event payloads.",
  );
  monitor.close();
  dedupe.destroy();
}

async function testCapacityRefusal() {
  let now = 2_000_000n;
  const refused = [];
  const monitor = new TransportMonitorAdapter(
    {
      deliverToDedupe() {
        assert.fail("Order-offline work must remain buffered.");
      },
      deliverToOrder() {
        assert.fail("Order-offline work must not bypass to order.");
      },
    },
    {
      now: () => now,
      reservoir: {
        databasePath: join(root, "capacity.sqlite"),
        capacity: {
          maxPendingRows: 1,
        },
      },
    },
  );
  monitor.lifecycle.subscribe("ingressRefused", (event) => refused.push(event));
  monitor.updateComponentHealth("causal-order", { state: "offline" });

  const accepted = await monitor.ingest(createEvent("capacity-accepted", ++now));
  assert.equal(accepted.forwardedTo, "buffer");
  assert.equal(accepted.admission.httpStatus, 202);

  await assert.rejects(
    monitor.ingest(createEvent("capacity-refused", ++now)),
    (error) => {
      assert.ok(error instanceof MonitorCapacityRefusedError);
      assert.equal(error.httpStatus, 503);
      assert.equal(error.limitingDimension, "pending_rows");
      return true;
    },
  );

  await monitor.lifecycle.flush(1_000n);
  const raw = monitor.getSnapshot();
  assert.equal(raw.reservoir.totalPendingRows, 1);
  const capacity = monitor.capacity.getSnapshot();
  assert.equal(capacity.admission.posture, "refusing");
  assert.equal(capacity.admission.limitingDimension, "pending_rows");
  assert.equal(capacity.usage.pendingRows, 1);
  assert.equal(capacity.counters.refusedTotal, 1);
  assert.equal(refused.length, 1);
  assert.equal(refused[0].limitingDimension, "pending_rows");
  monitor.close();
}

async function testFileBackedRestartAndReplay() {
  let now = 3_000_000n;
  const databasePath = join(root, "restart.sqlite");
  const first = new TransportMonitorAdapter(
    {
      deliverToDedupe() {
        assert.fail("Order-offline work must be buffered before restart.");
      },
      deliverToOrder() {
        assert.fail("Order-offline work must not bypass before restart.");
      },
    },
    {
      now: () => now,
      reservoir: { databasePath },
      replay: { healthConfirmationHeartbeats: 2 },
    },
  );
  first.updateComponentHealth("causal-order", { state: "offline" });
  const buffered = await first.ingest(createEvent("restart-replay", ++now));
  assert.equal(buffered.forwardedTo, "buffer");
  assert.equal(first.getSnapshot().reservoir.totalPendingRows, 1);
  first.close();

  const dedupe = new DedupeGateway({ nowProvider: () => now });
  const replayContexts = [];
  const ordered = [];
  const second = new TransportMonitorAdapter(
    {
      deliverToDedupe(event, context) {
        const decision = dedupe.filterWithResult(event);
        replayContexts.push(context);
        if (decision.accepted) ordered.push(event.id);
      },
      deliverToOrder() {
        assert.fail("Recovery replay must return through dedupe.");
      },
    },
    {
      now: () => now,
      reservoir: { databasePath },
      replay: { healthConfirmationHeartbeats: 2 },
    },
  );

  second.updateComponentHealth("causal-order", { state: "offline" });
  second.updateComponentHealth("causal-order", { state: "online" });
  for (let index = 0; index < 3; index += 1) {
    now += 1n;
    second.observeHeartbeat("dedupe", now);
    second.observeHeartbeat("causal-order", now);
  }

  for (let attempt = 0; attempt < 10; attempt += 1) {
    await second.reconcileRecovery(10);
    if (second.getSnapshot().reservoir.totalPendingRows === 0) break;
  }

  assert.equal(second.getSnapshot().reservoir.totalPendingRows, 0);
  assert.deepEqual(ordered, ["restart-replay"]);
  assert.equal(replayContexts.length, 1);
  assert.equal(replayContexts[0].replay, true);
  assert.equal(replayContexts[0].deliveryMode, "replay_through_dedupe");
  assert.equal(second.getReplaySnapshot().state, "completed");
  second.close();
  dedupe.destroy();
}

function createEvent(id, now) {
  return {
    id,
    nodeId: "stack-contract-node",
    clock: {
      physicalTimeMs: now,
      logicalCounter: 0,
      nodeId: "stack-contract-node",
    },
    sequence: now,
    payload: {
      marker: "sensitive-payload-marker",
    },
  };
}
