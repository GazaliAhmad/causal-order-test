# @causal-order/testing

Systems-testing and runtime-validation tooling for the `causal-order` stack.

Status: ready for early use. The package is usable now, but the CLI and library surface may still evolve before `1.0.0`.

## Relationship to `causal-order`, `@causal-order/dedupe`, and `@causal-order/transport`

`@causal-order/testing` is the deployment-style test harness for the `causal-order` ecosystem.

It is meant to exercise the runtime path around:

- `causal-order`: the ordering core
- `@causal-order/dedupe`: the duplicate-filtering layer in front of the ordering core
- `@causal-order/transport`: transport implementations exercised through the adapter runtime

In other words, this package is not another processing stage in the pipeline. It is the simulation, fault-injection, and runtime-validation harness used to test how `causal-order` and `@causal-order/dedupe` behave under realistic deployment pressure, and the adapter runtime is specifically intended to exercise `@causal-order/transport` implementations under the same harness.

Conceptually:

```text
simulated nodes -> @causal-order/transport -> @causal-order/dedupe -> causal-order
         ^                    ^
         |                    |
         +---- @causal-order/testing ----+
              workload, faults, adapter runtime,
              summaries, and runtime validation
```

## Quickstart for `@causal-order/transport`

If you want the full `/testing` suite to exercise `@causal-order/transport`, install the packages and run the adapter runtime against the published transport adapter entrypoint.

Make sure you install the latest published `@causal-order/transport` package so the `@causal-order/transport/testing` entrypoint is available.

```bash
npm install @causal-order/testing @causal-order/transport @causal-order/dedupe causal-order
causal-order-testing-adapter-runtime --adapter @causal-order/transport/testing --duration 20m --time-scale 60 --profile expected-production-3way-mesh
```

Then inspect the latest run:

```bash
causal-order-testing-latest
causal-order-testing-summary artifacts/runs/<run-folder>
```

This path is meant for consumers who want to validate the real WebSocket + JSON transport implementation under the `/testing` suite without writing custom harness glue.

As of `v0.2.1`, the summary and compare tools are dedupe-aware for adapter runs. When duplicate traffic is injected and then correctly suppressed by the dedupe layer, the reporting now uses the accepted and dropped counters instead of treating the raw delivery surplus as duplicate leakage.

As of `v0.2.2`, the summary and compare tools also understand the wall-clock artifact shape produced by `@causal-order/transport` under `artifacts/transport-runs/`. That means the published CLI can now read both:

- `/testing` adapter-runtime artifacts under `artifacts/runs/`
- `/transport` wall-clock artifacts under `artifacts/transport-runs/`

If you want a cleaner transport sanity run before moving to the more realistic stress profiles, use `transport-sanity-mesh`:

```bash
causal-order-testing-adapter-runtime --adapter @causal-order/transport/testing --duration 10m --time-scale 60 --node-ids edge-a,edge-b,edge-c,edge-d,edge-e,edge-f,edge-g,edge-h --profile transport-sanity-mesh --run-name transport-sanity-8node-10m
```

## What It Does

This package gives you a deployment-style harness for stressing the `causal-order` stack under realistic conditions such as:

- workload profiles
- topology expansion through `--node-ids`
- dark-node and jitter-node fault injection
- adapter-driven transport simulation through a pluggable harness contract
- rejoin-aware recovery pacing
- run artifact generation and summary tooling

## Install

From npm as a user of the package:

```bash
npm install @causal-order/testing @causal-order/transport @causal-order/dedupe causal-order
```

The package expects the full stack to be installed by the consumer: `@causal-order/transport -> @causal-order/dedupe -> causal-order`.

## Quick Start

Run a short deployment-style simulation against the installed stack:

```bash
causal-order-testing-runtime --duration 5m --time-scale 60 --profile expected-production-3way-mesh
```

Run the same workload against a custom transport adapter:

```bash
causal-order-testing-adapter-runtime --adapter ./dist/my-harness-adapter.js --duration 5m --time-scale 60 --profile expected-production-3way-mesh
```

Then inspect the latest run:

```bash
causal-order-testing-latest
causal-order-testing-summary artifacts/runs/<run-folder>
```

The package writes run artifacts under `artifacts/runs/` in the caller's working directory by default.

If you are inspecting a wall-clock transport run produced by the `@causal-order/transport` repo harness instead, point the same summary and compare commands at the run folder under `artifacts/transport-runs/`:

```bash
causal-order-testing-summary artifacts/transport-runs/<run-folder>
causal-order-testing-compare artifacts/transport-runs/<older-run> artifacts/transport-runs/<newer-run>
```

For adapter-driven runs, interpret the summaries in this order:

- transport lifecycle and error counts
- dedupe accepted versus dropped counters
- final ordered count
- anomaly totals and types

That keeps the report aligned with the actual pipeline semantics:

```text
delivered -> dedupe accepted/dropped -> ordered
```

## CLI

Baseline runtime:

```bash
causal-order-testing-runtime --duration 20m --time-scale 60 --profile expected-production-3way-mesh
```

Rejoin-aware runtime:

```bash
causal-order-testing-runtime-rejoin --duration 20m --time-scale 60 --profile expected-production-mesh-dark-jitter --dark-nodes edge-b --jitter-nodes edge-c
```

Adapter runtime:

```bash
causal-order-testing-adapter-runtime --adapter ./dist/my-harness-adapter.js --duration 20m --time-scale 60 --profile expected-production-3way-mesh
```

Summaries:

```bash
causal-order-testing-latest
causal-order-testing-summary artifacts/runs/<run-folder>
causal-order-testing-compare artifacts/runs/<older-run> artifacts/runs/<newer-run>
causal-order-testing-duplicates artifacts/runs/<run-folder>
```

## Library API

The package also exposes the reusable config and harness helpers:

```ts
import {
  type HarnessAdapter,
  type HarnessAdapterFactory,
  type HarnessAdapterOptions,
  type HarnessError,
  type HarnessEventContext,
  type HarnessPeerState,
  buildConfig,
  buildRejoinHarnessConfig,
  parseDurationToMs,
  formatDuration,
  createSimulationClock,
} from "@causal-order/testing";
```

This is the intended public API for composition. The CLI runtime files remain package bins rather than import-first modules.

### Focused Subpaths

If you only want a narrower surface area for one part of the stack, the package also exposes focused subpaths:

- `@causal-order/testing/transport`
- `@causal-order/testing/dedupe`
- `@causal-order/testing/order`
- `@causal-order/testing/providers/default`

Use the top-level package when you want the full harness surface. Use the focused subpaths when you want clearer imports for transport adapters, dedupe-oriented provider work, or ordering-oriented provider work.

### Adapter Contract

Custom transport integrations are expected to export either `createHarnessAdapter` or a default factory that matches `HarnessAdapterFactory`.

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
    (event: SimulationEvent, context: { peerId?: string; connectionId?: string }) => void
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

The adapter runtime accepts package specifiers, subpath exports, local file paths, and `file://` URLs through `--adapter`.

### What the Adapter Does

The adapter runtime keeps ownership of:

- workload generation
- event timing, duplication, and chaos shaping
- pipeline-provider orchestration for the dedupe and ordering stages
- artifact generation and summary reporting

Your adapter is responsible for:

- starting the transport under test
- accepting synthetic `SimulationEvent` values from the harness through `send()`
- delivering those events through the real transport path
- calling `onEvent()` with the events that come back out of the transport implementation
- surfacing transport lifecycle and errors through `onPeerState()` and `onError()`

That means an adapter should be thin glue around a transport implementation, not a second copy of the harness.

### Testing `@causal-order/transport`

`@causal-order/transport` publishes a ready-made adapter entrypoint at `@causal-order/transport/testing`.

Use it when you want the `/testing` suite to drive the real transport implementation directly instead of writing a custom adapter. See the transport quickstart above for the install and runtime command.

## Applying It

Use the baseline runtime when you want to stress the installed stack with bundled workload profiles and fault injection.

Use the rejoin runtime when you want to simulate dark nodes, recovery windows, and rejoin pacing.

Use the adapter runtime when you already have a transport implementation and want to validate it under the same harness with a custom adapter.

Use the published `@causal-order/transport/testing` entrypoint when you specifically want the `/testing` suite to exercise `@causal-order/transport` directly.

Use `transport-sanity-mesh` when you want a low-noise sanity pass for transport behavior before moving to `typical-real-world-mesh` or the more aggressive production-like profiles.

Use the same summary and compare CLIs for `/transport` wall-clock artifacts when you want the published `@causal-order/testing` reporting layer to read long-run transport validation output directly.

For repository-specific development and release workflow details, see [`CONTRIBUTING.md`](https://github.com/GazaliAhmad/causal-order-test/blob/main/CONTRIBUTING.md).

## Notes

- Built-in workload profiles now resolve relative to the installed package instead of the caller's working directory.
- The harness now loads the dedupe and ordering path through a pipeline-provider boundary, with the published `causal-order` and `@causal-order/dedupe` packages used by the default provider.
- This extraction keeps the runtime harness and summary utilities together, but it does not include the original contract tests from the source repo.
- Default run artifacts still land under `artifacts/runs/` in the caller's working directory.
- `v0.2.1` tightens summary and comparison reporting so adapter-run verdicts follow the real accepted, dropped, and ordered counters more closely.
- `v0.2.2` extends that reporting layer so the same published CLI can also read `/transport` wall-clock artifacts under `artifacts/transport-runs/`.
