# @causal-order/testing

Qualify the `causal-order` package stack under transport faults, downstream outages, dedupe bypass, buffered recovery, and replay. `@causal-order/testing` drives installed packages, records operational evidence, and produces scenario-aware verdicts.

Published package version: `v0.3.0`

## Stack Position

```text
@causal-order/transport -> [@causal-order/monitor] -> @causal-order/dedupe -> causal-order
```

The normal delivery path is transport to dedupe to causal ordering. When enabled, monitor sits between transport and dedupe to provide health-aware routing, bounded buffering, degraded operation, and controlled recovery. Buffered events replay through restored dedupe before returning to causal ordering.

`@causal-order/testing` sits outside that delivery path:

```text
@causal-order/testing = workload + faults + orchestration + artifacts + verdicts
```

The harness does not replace or reimplement transport, monitoring, deduplication, or causal ordering. Those behaviors remain owned by the installed packages.

## Install and Requirements

Full monitor-aware stack:

```bash
npm install @causal-order/testing @causal-order/transport @causal-order/monitor @causal-order/dedupe causal-order
```

Stack without monitor:

```bash
npm install @causal-order/testing @causal-order/transport @causal-order/dedupe causal-order
```

- Node.js `>=22.13.0`
- ESM-only output
- CI qualification on Node 22 and Node 24
- Node 24 release/publish runtime

| Package | Qualified line | Role |
| --- | --- | --- |
| `causal-order` | `1.0.x` | causal ordering runtime |
| `@causal-order/dedupe` | `1.2.x` | structured duplicate filtering |
| `@causal-order/monitor` | `0.5.x` | optional buffering, routing, and replay |
| `@causal-order/transport` | `>=0.1.2 <0.2.0` | transport runtime and testing adapter |

## When to Use It

Use this package to:

- validate the installed stack rather than isolated substitutes
- inject transport, dedupe, and causal-order outages
- verify monitor routing, buffering, replay, and retry behavior
- distinguish expected degraded operation from contract failure
- retain artifacts for operational inspection and release qualification

### When Not to Use It

This package is not:

- an application runtime or production delivery stage
- a replacement for package-owned unit and integration tests
- a durable queue, monitoring service, or dedupe implementation
- a benchmark result that applies independently of the selected profile, adapter, and environment

## Runtime Validation

Use the transport package's published testing adapter to exercise the real transport path:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --duration 20m \
  --time-scale 60 \
  --profile expected-production-3way-mesh
```

Run the built-in deployment simulation without a transport adapter:

```bash
causal-order-testing-runtime \
  --duration 20m \
  --time-scale 60 \
  --profile expected-production-3way-mesh
```

Run a rejoin-aware profile:

```bash
causal-order-testing-runtime-rejoin \
  --duration 20m \
  --time-scale 60 \
  --profile expected-production-mesh-dark-jitter \
  --dark-nodes edge-b \
  --jitter-nodes edge-c
```

Artifacts are written under `artifacts/runs/` in the caller's working directory unless `--output-dir` is supplied.

## Monitor contracts

Healthy monitor flow:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --monitor \
  --duration 20m \
  --time-scale 60 \
  --profile monitor-healthy-rolling-4h \
  --monitor-scenario monitor-healthy-rolling-4h \
  --run-name monitor-healthy
```

Order outage with buffered recovery through dedupe:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --monitor \
  --duration 20m \
  --time-scale 60 \
  --profile monitor-order-outage \
  --monitor-scenario monitor-order-outage \
  --run-name monitor-order-outage
```

Dedupe outage with explicit throttled bypass:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --monitor \
  --duration 20m \
  --time-scale 60 \
  --profile monitor-dedupe-bypass \
  --monitor-scenario monitor-dedupe-bypass \
  --run-name monitor-dedupe-bypass
```

Replay failure and retry backoff:

```bash
causal-order-testing-adapter-runtime \
  --adapter @causal-order/transport/testing \
  --monitor \
  --duration 20m \
  --time-scale 60 \
  --profile monitor-replay-retry-backoff \
  --monitor-scenario monitor-replay-retry-backoff \
  --run-name monitor-replay-retry
```

The core distinction is contractual:

- `monitor-order-outage` buffers work and must replay through restored dedupe.
- `monitor-dedupe-outage` permits monitor's throttled direct-to-order bypass; duplicates can reach causal ordering because dedupe is not on that degraded route.

Compatibility aliases remain accepted:

| Accepted alias | Canonical scenario |
| --- | --- |
| `monitor-recovery-through-dedupe` | `monitor-order-outage` |
| `monitor-dedupe-bypass` | `monitor-dedupe-outage` |

Artifacts record canonical identifiers so equivalent runs remain comparable.

## Verdicts

Adapter runs write a scenario-aware verdict to `summary.json`:

| Verdict | Meaning |
| --- | --- |
| `pass` | execution and the expected stack contract succeeded |
| `pass_with_expected_degradation` | the configured bypass contract succeeded with explicitly permitted degradation |
| `fail_contract` | execution completed but required routing, replay, drain, dedupe, or ordering evidence was missing or violated |
| `invalid_run` | execution failed or was interrupted before contract validation completed |

`fail_contract` produces a non-zero process exit while preserving run artifacts.

Structured dedupe evidence records decision reasons and identity sources from `@causal-order/dedupe@1.2.x`. Monitor summaries can also include versioned operator, capacity, and lifecycle snapshots, lifecycle-flush status, replay evidence, and bounded monitor-operation metrics.

## Inspect runs

```bash
causal-order-testing-latest
causal-order-testing-summary artifacts/runs/<run-folder>
causal-order-testing-compare artifacts/runs/<older-run> artifacts/runs/<newer-run>
causal-order-testing-duplicates artifacts/runs/<run-folder>
```

The summary and comparison commands also read compatible wall-clock transport runs under `artifacts/transport-runs/`.

Read adapter results in pipeline order:

```text
transport delivered
  -> dedupe accepted/dropped
  -> causal-order ordered/anomalies
```

Monitor-enabled runs add routing, buffering, replay, retry, capacity, lifecycle, and final-drain evidence.

## Command surface

| Command | Purpose |
| --- | --- |
| `causal-order-testing-runtime` | built-in deployment simulation |
| `causal-order-testing-runtime-rejoin` | rejoin-aware deployment simulation |
| `causal-order-testing-adapter-runtime` | adapter-driven installed-stack validation |
| `causal-order-testing-latest` | locate and summarize the latest run |
| `causal-order-testing-summary` | render one run report |
| `causal-order-testing-compare` | compare two runs |
| `causal-order-testing-duplicates` | inspect duplicate leakage evidence |

Use `--help` on any command for the complete option surface.

## Library surface

The root export provides configuration, simulation, scenario, and adapter contracts:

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
  type HarnessPipelineProvider,
} from "@causal-order/testing";
```

Focused exports:

- `@causal-order/testing/transport`
- `@causal-order/testing/dedupe`
- `@causal-order/testing/order`
- `@causal-order/testing/providers/default`

The CLI runtime modules are package executables, not import-first public modules.

## Integration and package history

- [Integration reference](https://github.com/GazaliAhmad/causal-order-test/blob/main/docs/integration-reference.md)
- [Changelog](https://github.com/GazaliAhmad/causal-order-test/blob/main/CHANGELOG.md)
- [Roadmap](https://github.com/GazaliAhmad/causal-order-test/blob/main/ROADMAP.md)
- [Contributing](https://github.com/GazaliAhmad/causal-order-test/blob/main/CONTRIBUTING.md)

The integration reference retains the detailed adapter contract, runtime ownership, artifact interpretation, transport workflow, monitor scenario catalog, and operational notes that previously lived in this README.

## License

[MIT](https://github.com/GazaliAhmad/causal-order-test/blob/main/LICENSE)
