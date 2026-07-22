import assert from "node:assert/strict";

import {
  ShutdownCoordinator,
  TerminalDrainError,
} from "../.build/src/shutdown-coordinator.js";

await testRepeatedSuccessfulShutdown();
await testStopRejectionCleanup();
await testStopTimeoutCleanup();
await testMonitorOperationFailure();
await testMonitorNoProgress();
await testReconcileRejection();
await testLifecycleRejection();
await testLifecycleTimeout();
await testOrderingRejection();

process.stdout.write("Shutdown coordinator contract passed.\n");

async function testRepeatedSuccessfulShutdown() {
  const fixture = createFixture();
  const coordinator = new ShutdownCoordinator(fixture.options);
  const first = coordinator.runToEvidenceReady();
  const second = coordinator.runToEvidenceReady();
  assert.equal(first, second);
  await first;
  coordinator.markVerdictDerived();
  let closeCount = 0;
  await Promise.all([
    coordinator.closeResources(() => {
      closeCount += 1;
    }),
    coordinator.closeResources(() => {
      closeCount += 1;
    }),
  ]);
  assert.equal(fixture.stopCount(), 1);
  assert.equal(fixture.queueCloseCount(), 1);
  assert.equal(fixture.ingressDrainCount(), 1);
  assert.equal(closeCount, 1);
  assert.equal(coordinator.phase, "resources_closed");
  assert.equal(coordinator.lastCompletedPhase, "evidence_finalizing");
}

async function testStopRejectionCleanup() {
  const fixture = createFixture({
    stop: () => Promise.reject(new Error("intentional stop rejection")),
  });
  const coordinator = new ShutdownCoordinator(fixture.options);
  const run = coordinator.runToEvidenceReady();
  await assert.rejects(run, /intentional stop rejection/);
  assert.equal(run, coordinator.runToEvidenceReady());
  const cleanup = coordinator.runFailureCleanup();
  assert.equal(cleanup, coordinator.runFailureCleanup());
  const result = await cleanup;
  assert.equal(result.transportStopped, false);
  assert.ok(result.errors.length >= 1);
  assert.equal(fixture.boundary(), "unsafe");
  coordinator.markFailureVerdictDerived();
  let closeCount = 0;
  await Promise.all([
    coordinator.closeResourcesForFailureCleanup(() => {
      closeCount += 1;
    }),
    coordinator.closeResourcesForFailureCleanup(() => {
      closeCount += 1;
    }),
  ]);
  assert.equal(closeCount, 1);
  assert.equal(fixture.stopCount(), 1);
  assert.equal(fixture.queueCloseCount(), 1);
}

async function testStopTimeoutCleanup() {
  const fixture = createFixture({
    timeoutMs: 25,
    stop: () => new Promise(() => {}),
  });
  const coordinator = new ShutdownCoordinator(fixture.options);
  const startedAt = Date.now();
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    (error) =>
      error instanceof TerminalDrainError &&
      error.phase === "transport_stopping",
  );
  const result = await coordinator.runFailureCleanup();
  assert.ok(Date.now() - startedAt < 500);
  assert.equal(result.transportStopped, false);
  assert.equal(fixture.boundary(), "unsafe");
  assert.equal(fixture.queueCloseCount(), 1);
}

async function testMonitorNoProgress() {
  let reconcileCount = 0;
  const monitor = createMonitor({
    pendingRows: 1,
    replayState: "completed",
    gateClosed: true,
    reconcile: () => {
      reconcileCount += 1;
      return null;
    },
  });
  const fixture = createFixture({ monitor, timeoutMs: 1_000 });
  const coordinator = new ShutdownCoordinator(fixture.options);
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    (error) =>
      error instanceof TerminalDrainError &&
      error.phase === "monitor_recovering" &&
      error.state.pendingRows === 1,
  );
  assert.equal(reconcileCount, 3);
  const result = await coordinator.runFailureCleanup();
  assert.equal(result.orderingSettled, true);
  assert.equal(fixture.queueCloseCount(), 1);
}

async function testMonitorOperationFailure() {
  const trackerFailure = new Error("intentional monitor tracker failure");
  const fixture = createFixture({
    tracker: {
      drain: () => Promise.reject(trackerFailure),
      getSnapshot: () => ({ pendingOperations: 0, hasFailure: 1 }),
    },
  });
  const coordinator = new ShutdownCoordinator(fixture.options);
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    (error) =>
      error instanceof TerminalDrainError &&
      error.phase === "monitor_operations_draining",
  );
  const cleanup = await coordinator.runFailureCleanup();
  assert.equal(cleanup.monitorOperationsDrained, false);
  assert.ok(cleanup.errors.length >= 1);
}

async function testReconcileRejection() {
  const monitor = createMonitor({
    pendingRows: 1,
    replayState: "completed",
    gateClosed: true,
    reconcile: () => Promise.reject(new Error("intentional reconcile rejection")),
  });
  const fixture = createFixture({ monitor });
  const coordinator = new ShutdownCoordinator(fixture.options);
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    /intentional reconcile rejection/,
  );
  const cleanup = await coordinator.runFailureCleanup();
  assert.equal(cleanup.orderingSettled, true);
}

async function testLifecycleRejection() {
  let flushCount = 0;
  const monitor = createMonitor({
    flush: () => {
      flushCount += 1;
      return Promise.reject(new Error("intentional lifecycle rejection"));
    },
  });
  const fixture = createFixture({ monitor });
  const coordinator = new ShutdownCoordinator(fixture.options);
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    (error) =>
      error instanceof TerminalDrainError &&
      error.phase === "lifecycle_draining",
  );
  const cleanup = await coordinator.runFailureCleanup();
  assert.equal(flushCount, 1);
  assert.equal(cleanup.lifecycleDrained, false);
  assert.equal(cleanup.orderingSettled, true);
}

async function testOrderingRejection() {
  const orderingFailure = new Error("intentional ordering rejection");
  const fixture = createFixture({
    orderingPromise: Promise.reject(orderingFailure),
  });
  const coordinator = new ShutdownCoordinator(fixture.options);
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    /intentional ordering rejection/,
  );
  const cleanup = await coordinator.runFailureCleanup();
  assert.equal(cleanup.orderingSettled, false);
  assert.ok(cleanup.errors.length >= 1);
  assert.equal(fixture.queueCloseCount(), 1);
}

async function testLifecycleTimeout() {
  const monitor = createMonitor({
    flush: () => new Promise(() => {}),
  });
  const fixture = createFixture({ monitor, timeoutMs: 25 });
  const coordinator = new ShutdownCoordinator(fixture.options);
  const startedAt = Date.now();
  await assert.rejects(
    coordinator.runToEvidenceReady(),
    (error) =>
      error instanceof TerminalDrainError &&
      error.phase === "lifecycle_draining",
  );
  const cleanup = await coordinator.runFailureCleanup();
  assert.ok(Date.now() - startedAt < 500);
  assert.equal(cleanup.lifecycleDrained, false);
}

function createFixture(overrides = {}) {
  let stopCount = 0;
  let queueCloseCount = 0;
  let ingressDrainCount = 0;
  let boundary = "open";
  const tracker = {
    pendingOperations: 0,
    async drain() {},
    getSnapshot() {
      return { pendingOperations: this.pendingOperations };
    },
  };
  const adapter = {
    async start() {},
    stop() {
      stopCount += 1;
      return overrides.stop?.() ?? Promise.resolve();
    },
    async send() {},
    onEvent() {
      return () => {};
    },
    onPeerState() {
      return () => {};
    },
    onError() {
      return () => {};
    },
  };
  const options = {
    adapter,
    monitorAdapter: overrides.monitor ?? null,
    monitorOperations: overrides.tracker ?? tracker,
    eventQueue: {
      close() {
        queueCloseCount += 1;
      },
    },
    orderingPromise: overrides.orderingPromise ?? Promise.resolve(),
    shutdownTimeoutMs: overrides.timeoutMs ?? 500,
    replayBatchSize: 10,
    simulationNowMs: () => BigInt(Date.now()),
    timeScale: 1,
    async drainIngress() {
      ingressDrainCount += 1;
    },
    stopPeriodicRecovery() {},
    markTransportCallbackBoundaryClosed() {
      boundary = "closed";
    },
    markTransportCallbackBoundaryUnsafe() {
      boundary = "unsafe";
    },
    getTransportCallbackViolation: () => null,
    observeRecoveryHealth() {},
  };
  return {
    options,
    stopCount: () => stopCount,
    queueCloseCount: () => queueCloseCount,
    ingressDrainCount: () => ingressDrainCount,
    boundary: () => boundary,
  };
}

function createMonitor(overrides = {}) {
  const pendingRows = overrides.pendingRows ?? 0;
  const replayState = overrides.replayState ?? "idle";
  const gateClosed = overrides.gateClosed ?? false;
  return {
    ingest() {},
    updateComponentHealth() {},
    observeHeartbeat() {},
    getSnapshot() {
      return {
        reservoir: {
          totalPendingRows: pendingRows,
          retryWaitingRows: 0,
        },
      };
    },
    getReplaySnapshot() {
      return {
        state: replayState,
        queuedEventCount: pendingRows,
        deliveredEventCount: 0,
        nextRetryAt: null,
        lastError: null,
      };
    },
    getOperatorSnapshot() {
      return {
        backlog: { totalRows: pendingRows },
        replay: {
          gateClosed,
          backlogRemainingRows: pendingRows,
        },
      };
    },
    getLifecycleSnapshot() {
      return { queueDepth: 0 };
    },
    flushLifecycle: overrides.flush ??
      (() =>
        Promise.resolve({
          status: "drained",
          queueDepth: 0,
          activeDispatch: false,
        })),
    reconcileRecovery: overrides.reconcile ?? (() => null),
    close() {},
  };
}
