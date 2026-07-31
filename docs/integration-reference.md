# `@causal-order/testing` Integration Reference

This document retains the detailed integration, adapter, reporting, and operational material separated from the npm-facing README in the `0.3.0` release line, updated for the `0.3.1` terminal-shutdown contract and the `0.3.2` explicit transport-fault scenarios.

## Package and stack ownership

`@causal-order/testing` is the deployment-style harness for the `causal-order` ecosystem. It exercises:

- `causal-order`: causal ordering
- `@causal-order/dedupe`: duplicate filtering before ordering
- `@causal-order/transport`: transport implementations driven through an adapter
- `@causal-order/monitor`: optional health-aware buffering, degraded routing, and replay between transport and downstream delivery

The harness owns:

- synthetic workload generation
- event timing, duplication, and chaos shaping
- fault injection
- adapter and pipeline-provider orchestration
- artifact collection
- summary, comparison, and contract verdicts

The installed packages retain ownership of their runtime behavior and state. The harness does not become another pipeline stage or a second implementation of transport, monitor, dedupe, or causal ordering.

## Pipeline shapes

Without monitor:

```text
@causal-order/transport -> @causal-order/dedupe -> causal-order
```

With monitor:

```text
@causal-order/transport -> @causal-order/monitor -> @causal-order/dedupe -> causal-order
```

The exception is monitor's deliberate `dedupe_bypass_throttled` degraded route. That route sends directly to causal ordering and can expose duplicates because dedupe is unavailable.

## Transport integration

`@causal-order/transport` publishes a ready-made adapter at `@causal-order/transport/testing`:

```bash
npm install @causal-order/testing @causal-order/transport @causal-order/dedupe causal-order

causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --adapter-max-in-flight-sends-per-peer 4096 \
  --duration 20m \
  --time-scale 60 \
  --profile expected-production-3way-mesh
```

This validates the published WebSocket and JSON transport implementation without custom harness glue.

For a lower-noise transport pass before heavier stress profiles:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --duration 10m \
  --time-scale 60 \
  --node-ids edge-a,edge-b,edge-c,edge-d,edge-e,edge-f,edge-g,edge-h \
  --profile transport-sanity-mesh \
  --run-name transport-sanity-8node-10m
```

## Custom adapter contract

A custom transport integration exports `createHarnessAdapter` or a default factory matching `HarnessAdapterFactory`.

```ts
import type {
  HarnessAdapterFactory,
  SimulationEvent,
} from "@causal-order/testing";

export const createHarnessAdapter: HarnessAdapterFactory = async ({
  nodeIds,
  runDir,
  log,
}) => {
  const eventHandlers = new Set<
    (
      event: SimulationEvent,
      context: { peerId?: string; connectionId?: string },
    ) => void
  >();

  return {
    async start() {
      log?.(`starting adapter for ${nodeIds.length} nodes in ${runDir}`);
    },
    async stop() {},
    async send(event) {
      for (const handler of eventHandlers) {
        handler(event, {
          peerId: event.nodeId,
          connectionId: `${event.nodeId}-example`,
        });
      }
    },
    onEvent(handler) {
      eventHandlers.add(handler);
      return () => eventHandlers.delete(handler);
    },
    onPeerState() {
      return () => {};
    },
    onError() {
      return () => {};
    },
  };
};
```

The adapter is responsible for:

- starting and stopping the transport under test
- accepting synthetic events through `send()`
- delivering events through the real transport path
- invoking `onEvent()` for transport output
- reporting peer lifecycle through `onPeerState()`
- reporting transport errors through `onError()`

Keep adapters as thin integration glue. Workload generation, fault policy, dedupe/order orchestration, artifacts, and verdicts remain harness responsibilities.

### Transport stop barrier

`HarnessAdapter.stop()` is the transport completion barrier, not merely a request to begin shutdown. An adapter may still invoke `onEvent()`, `onPeerState()`, or `onError()` while the returned promise is pending, and the harness continues to accept and process those callbacks. The promise must not resolve until transport ingress is stopped, all in-flight deliveries and callback work owned by the adapter have settled, and the adapter can guarantee that it will issue no new callback afterward.

The harness waits for this barrier before its terminal monitor recovery and before closing the causal-order input queue. Adapters retain the existing `Promise<void>` surface; no additional shutdown method or result type is required.

### Terminal shutdown sequence

The adapter runtime uses one ordered shutdown coordinator. A successful run advances through these phases:

1. `ingress_stopping`: stop producing new workload and wait for scheduled sends
   already owned by the harness.
2. `ingress_stopped`: stop periodic recovery work.
3. `transport_stopping`: invoke and await `HarnessAdapter.stop()`.
4. `transport_stopped`: close the callback boundary, yield once, capture the
   transport count at the barrier, and reject any post-stop callback.
5. `monitor_operations_draining`: await all tracked monitor ingestion, health,
   and recovery operations and require `pendingOperations === 0`.
6. `monitor_recovering`: run bounded final reconciliation until monitor durable
   recovery is terminal.
7. `monitor_drained`: preserve the final monitor, replay, operator, and capacity
   evidence.
8. `lifecycle_draining`: flush monitor lifecycle observation and require its
   queue and active dispatch to be empty.
9. `order_draining`: close the causal-order event queue only after monitor and
   lifecycle completion, then await ordering settlement.
10. `evidence_finalizing`: capture final counters and derive the verdict.
11. `resources_closed`: close monitor and dedupe resources after verdict
    derivation.

The recorded phase list begins at `running`. Milestones additionally identify the exact ingress stop, adapter-stop start and resolution, monitor-operation drain, reconciliation passes, monitor terminal state, lifecycle drain, event queue closure, ordering settlement, and verdict derivation.

### Monitor and lifecycle terminal requirements

Durable monitor recovery and lifecycle observation are separate completion conditions. Durable recovery is terminal only when all of the following are true:

- reservoir `totalPendingRows` and `retryWaitingRows` are zero
- replay state is `idle` or `completed`
- replay has no `nextRetryAt` and no `lastError`
- the operator snapshot exists and reports `gateClosed === false`
- operator backlog `totalRows` and replay `backlogRemainingRows` are zero
- harness-owned monitor `pendingOperations` is zero

These conditions prove that accepted durable work no longer remains behind the recovery gate. They do not prove that lifecycle subscribers have finished observing the resulting transitions. Lifecycle is terminal only when its flush reports `status: "drained"`, `queueDepth: 0`, and `activeDispatch: false`, and the lifecycle snapshot also reports `queueDepth: 0`.

### Bounded shutdown failures

All normal shutdown work shares one deadline derived from the configured maximum tail drain and time scale, with a one-second minimum and one-second allowance. Monitor reconciliation also fails after three consecutive passes with no observable progress. An aborted replay, expired deadline, pending monitor operation, unavailable or incomplete lifecycle drain, ordering failure, or callback after the transport barrier produces a phase-specific `TerminalDrainError` with code `ERR_TESTING_TERMINAL_DRAIN`.

Failure cleanup remains bounded and attempts each still-safe step: stop transport, drain tracked monitor work, capture monitor evidence, flush lifecycle, close the event queue, settle ordering, derive a failure verdict, and close resources. The original failure remains primary; later cleanup failures are retained separately instead of replacing it. Failed or interrupted runs use `invalid_run` and exit non-zero. A completed scenario whose contract is not satisfied uses `fail_contract` and also exits non-zero.

### Shutdown summary evidence

Adapter `summary.json` includes a `shutdown` object with:

- current, completed, and last-completed phases
- ordered milestone history
- transport receives captured at the stop barrier and callback-boundary state
- ordered count captured after ordering drain
- verdict-derived and resources-closed flags
- interruption request and signal
- shutdown timeout and no-progress limits
- remaining scheduled sends and final monitor-operation tracker
- phase-specific primary failure and a bounded list of cleanup errors
- failure-cleanup completion flags when cleanup was required

This evidence explains whether a final counter was captured before or after its owning barrier. Internal coordinator types and fixtures are not package exports.

Adapter specifiers may be package names, package subpaths, local file paths, or `file://` URLs.

## Pipeline providers

The default provider uses the installed `causal-order` and `@causal-order/dedupe` packages. Monitor mode dynamically loads `@causal-order/monitor` unless another monitor module is configured.

The provider boundary owns:

- clock construction
- dedupe gateway construction and lifecycle
- optional monitor adapter construction and lifecycle
- causal-order streaming

Focused provider-related exports are available from:

- `@causal-order/testing/dedupe`
- `@causal-order/testing/order`
- `@causal-order/testing/providers/default`

## Monitor scenario catalog

| Scenario | Expected contract |
| --- | --- |
| `monitor-healthy-rolling-4h` | normal flow, no bypass, no recovery replay |
| `monitor-transport-outage-burst` | transport disconnect/reconnect evidence without invented downstream degradation |
| `monitor-transport-dedupe-outage` | overlapping transport disconnect and dedupe outage with scenario-aware bypass evidence |
| `monitor-transport-order-outage` | overlapping transport disconnect and causal-order outage with buffered recovery |
| `monitor-transport-dedupe-order-outage` | overlapping transport, dedupe, and causal-order outage with full-outage recovery |
| `monitor-dedupe-outage` | throttled dedupe bypass with explicitly permitted duplicate exposure |
| `monitor-order-outage` | order buffering followed by replay through restored dedupe |
| `monitor-dual-outage` | full-outage buffering followed by replay through restored dedupe |
| `monitor-replay-retry-backoff` | injected replay failure, retry wait, later recovery, and final drain |

Compatibility aliases:

- `monitor-dedupe-bypass` -> `monitor-dedupe-outage`
- `monitor-recovery-through-dedupe` -> `monitor-order-outage`

The old recovery-through-dedupe name remains accepted because it was part of monitor's published testing catalog. It does not map to dedupe bypass.

## Monitor runtime evidence

Monitor-enabled adapter runs can produce:

- `monitor-heartbeats.ndjson`
- `monitor-health.ndjson`
- `monitor-replay.ndjson`
- `monitor-summary.json`

The monitor summary can include:

- raw final monitor snapshot
- replay snapshot
- versioned operator snapshot
- versioned capacity snapshot
- versioned lifecycle snapshot
- lifecycle flush result
- routing and delivery-mode counters
- normal and replay deliveries into dedupe
- replay failure and retry evidence
- final pending-row and drain evidence
- harness-owned monitor operation depth and configured bound

Monitor uses built-in `node:sqlite`; no separate SQLite package is required.

## Dedupe evidence

The default provider uses `DedupeGateway#filterWithResult()` from `@causal-order/dedupe@1.2.x` once per delivery.

Artifacts can report:

- `accepted`
- `duplicate`
- `accepted_without_identity`
- identity source `id`
- identity source `node_sequence`
- identity source `none`

A correctly suppressed duplicate is a successfully handled delivery. Monitor replay must acknowledge that outcome rather than leaving the row pending solely because dedupe emitted no new causal-order input.

## Artifact layout

Default adapter and deployment artifacts:

```text
artifacts/runs/<timestamp-and-run-name>/
```

The exact files depend on runtime mode and can include:

- `summary.json`
- `run-config.json`
- `heartbeats.ndjson`
- `lifecycle.ndjson`
- `anomalies.ndjson`
- `duplicate-leaks.ndjson`
- monitor-specific NDJSON and summary files
- orchestrator, collector, or node logs

The summary and comparison commands also accept compatible transport-owned wall-clock runs:

```text
artifacts/transport-runs/<run-folder>/
```

## Report interpretation

For adapter-driven runs, read counters in pipeline order:

1. transport lifecycle, delivered events, and errors
2. dedupe accepted versus dropped decisions
3. causal-order ordered count
4. anomaly totals, severities, and types
5. monitor routing, buffering, replay, retry, and drain evidence when enabled

For `0.3.1` release qualification, a positive non-bypass verdict is not accepted from the verdict label alone. Final evidence must also show:

- `simulation.sent === transport.receivedEvents`
- dedupe accepted plus duplicate decisions equal transport receives
- `stream.orderedEvents === simulation.generated`
- no causal-order `duplicate_event` anomaly
- monitor pending rows and tracked operations equal zero
- lifecycle queue depth equals zero and lifecycle flush status is `drained`
- shutdown reaches `resources_closed` after verdict derivation

The deliberate dedupe-bypass scenario is the scoped exception to dedupe and ordered/generated equality. It must return `pass_with_expected_degradation`, record the bypass and any duplicate exposure explicitly and still satisfy transport equality and complete terminal drain.

Expected dedupe suppression is not duplicate leakage. A duplicate anomaly after an explicit monitor bypass has a different meaning from a duplicate anomaly on the normal or replay-through-dedupe path.

## CLI reference

Baseline runtime:

```bash
causal-order-testing-runtime --duration 20m --time-scale 60 --profile expected-production-3way-mesh
```

Rejoin runtime:

```bash
causal-order-testing-runtime-rejoin --duration 20m --time-scale 60 --profile expected-production-mesh-dark-jitter --dark-nodes edge-b --jitter-nodes edge-c
```

Adapter runtime:

```bash
causal-order-testing-adapter-runtime --adapter ./dist/my-harness-adapter.js --duration 20m --time-scale 60 --profile expected-production-3way-mesh
```

Reporting:

```bash
causal-order-testing-latest
causal-order-testing-summary artifacts/runs/<run-folder>
causal-order-testing-compare artifacts/runs/<older-run> artifacts/runs/<newer-run>
causal-order-testing-duplicates artifacts/runs/<run-folder>
```

Every command supports `--help`.

## Library API

The root package exports the reusable configuration, adapter, scenario, clock, and harness contracts:

```ts
import {
  buildConfig,
  buildRejoinHarnessConfig,
  createSimulationClock,
  formatDuration,
  parseDurationToMs,
  resolveMonitorScenario,
  resolveMonitorScenarioId,
  type HarnessAdapter,
  type HarnessAdapterFactory,
  type HarnessAdapterOptions,
  type HarnessError,
  type HarnessEventContext,
  type HarnessPeerState,
  type HarnessPipelineProvider,
} from "@causal-order/testing";
```

Package subpaths:

- `@causal-order/testing/transport`
- `@causal-order/testing/dedupe`
- `@causal-order/testing/order`
- `@causal-order/testing/providers/default`

## Operational notes retained from earlier releases

- Built-in workload profiles resolve relative to the installed package rather than the caller's working directory.
- Default run artifacts land under `artifacts/runs/` unless overridden.
- The summary and comparison commands remain compatible with supported transport wall-clock artifacts.
- The pipeline-provider boundary keeps dedupe and ordering replaceable without moving their state into the harness core.
- Monitor-enabled runs expose replay phases, recovery transitions, failed replay sessions, and retry-horizon evidence without requiring manual NDJSON reconstruction.
- The adapter runtime accepts package specifiers, subpaths, local paths, and `file://` URLs.
- CLI runtime files remain package bins rather than import-first modules.

## Historical record

Release-by-release changes remain in [CHANGELOG.md](../CHANGELOG.md). Forward scope and completed milestones remain in [ROADMAP.md](../ROADMAP.md). No historical entries were removed as part of the README split.
