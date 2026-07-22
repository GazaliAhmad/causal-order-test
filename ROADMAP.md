# Roadmap

## Current Release: `v0.3.1` Shutdown and Stack Contract

### Goal

Qualify the harness against the current package stack:

```text
simulated nodes
  -> @causal-order/transport
  -> @causal-order/monitor
  -> @causal-order/dedupe
  -> causal-order
```

The monitor stage is optional for baseline runs and required for monitor-aware scenarios.

### Release scope

- require Node `>=22.13.0` and run CI on Node 22 and Node 24
- qualify `causal-order@1.0.x`, `@causal-order/dedupe@1.2.x`, `@causal-order/monitor@0.6.x`, and `@causal-order/transport@0.2.x`
- capture structured dedupe decisions without filtering a delivery twice
- preserve published monitor scenario names through explicit compatibility aliases
- distinguish expected dedupe-bypass degradation from replay-through-dedupe recovery
- make scenario contract failures produce non-zero exits while retaining artifacts
- serialize and bound harness-owned monitor operations before shutdown
- stop ingress and await the transport callback barrier before terminal monitor recovery
- reconcile monitor recovery to empty before lifecycle and ordering drain
- derive the final verdict only after transport, monitor, lifecycle, and ordering reach terminal state
- retain bounded, phase-specific evidence for timeout, no-progress, and callback-after-stop failures
- capture versioned monitor operator, capacity, and lifecycle evidence
- validate admission, capacity refusal, lifecycle isolation, restart, and replay through the installed stack
- validate the packed testing artifact from a clean ESM consumer

### Definition of done

- the exact dependency tree is recorded and contains dedupe `1.2.x`
- healthy, bypass, order-outage, dual-outage, and retry contracts have scenario-aware verdicts
- replay always returns through restored dedupe
- protective refusal is not reported as acceptance
- required pending work drains before downstream shutdown
- deterministic installed-stack and packed-consumer gates pass
- late delivery during transport stop is recovered without loss, post-stop mutation, or premature queue closure
- all positive non-bypass scenarios finish with sent equal to received and generated unique equal to ordered
- monitor rows, tracked operations, and lifecycle queue depth finish at zero
- the intentional negative control exits non-zero for its defined contract reason
- CI passes on Node 22 and Node 24; the single npm publish job runs on Node 24
- README, roadmap, changelog, package metadata, lockfile, profiles, and artifacts agree on `0.3.1`

## Following Iteration: Stricter Memory Model

### Goal

Make `@causal-order/testing` a thinner harness so it contributes less memory overhead during live runs and behaves more like a driver/observer around the installed stack:

`nodes -> @causal-order/transport -> [@causal-order/monitor] -> @causal-order/dedupe -> causal-order`

### Why This Iteration

The current published shape is much cleaner than earlier versions:

- transport is adapter-driven
- dedupe and ordering now sit behind a pipeline-provider boundary
- the full stack is consumer-supplied through peer dependencies
- focused package subpaths now expose narrower transport, dedupe, and ordering surfaces without splitting the package

But the harness still owns meaningful runtime state and coordination logic during a run:

- workload scheduling
- delivery queues
- recent-event memory
- anomaly and summary bookkeeping
- default-provider orchestration in harness-controlled processes

The next iteration should reduce that live-run footprint and make the stack under test more independent.

It should also preserve the newer reporting discipline:

- adapter-run verdicts should track the real accepted, dropped, and ordered counters
- wall-clock transport summaries should stay compatible with the published reporting CLIs
- summary heuristics should stay aligned with the runtime pipeline semantics
- future reporting changes should be validated against real installed-package runs, not only synthetic smoke output

## Design Direction

### Core Principle

During a live run, the harness should primarily:

- generate inputs
- inject faults
- observe outputs
- record artifacts

It should avoid becoming a meaningful participant in the memory profile of the system under test.

### Target Model

Move toward a thinner orchestration boundary where:

- the harness acts as a controller and observer
- transport, dedupe, and ordering state live more fully inside the installed stack
- validation work that needs heavier state can move to post-run analysis instead of the hot path

## Workstreams

### 1. Minimize Live Harness State

Reduce or bound in-memory structures owned by the harness runtime.

Candidate changes:

- shrink or eliminate recent-event caches where possible
- replace unbounded or large in-memory queues with tighter bounded delivery buffers
- make anomaly/sample retention stricter and more explicitly capped
- avoid keeping duplicate representations of the same event in multiple harness stages

Acceptance criteria:

- each long-lived harness collection has an explicit bound and documented reason
- no hot-path collection grows in proportion to total run duration without a hard cap

### 2. Push More Pipeline Behavior Outward

Use the pipeline-provider boundary more aggressively so the harness stops owning behavior that belongs to the stack under test.

Candidate changes:

- keep clock, dedupe, and ordering state inside provider-owned runtime boundaries
- thin the default provider so it looks more like glue and less like embedded runtime logic
- make it easier to swap in stricter external providers without changing harness internals

Acceptance criteria:

- the harness core does not directly depend on stack-specific runtime state shapes
- provider implementations own more of the stateful processing lifecycle

### 3. Separate Live-Run Collection From Heavy Analysis

Keep hot-path runtime collection minimal and shift expensive interpretation to after the run.

Candidate changes:

- store simpler runtime event logs during execution
- move heavier anomaly reconstruction or comparison logic into summary/report commands
- add explicit “capture now, analyze later” framing in code and docs
- keep report heuristics grounded in pipeline counters so post-run analysis does not drift away from runtime truth

Acceptance criteria:

- live runtime commands remain lightweight compared with post-run summary commands
- heavy diagnostics can be run after the fact without inflating live-run memory use

### 4. Add Memory-Focused Validation

Treat memory behavior as a first-class quality target for the harness.

Candidate changes:

- add profiling scenarios that compare harness RSS and heap behavior over time
- add smoke or CI checks that assert bounded artifact/sample growth
- document expected memory characteristics for baseline, rejoin, and adapter runtimes

Acceptance criteria:

- maintainers can explain the expected memory shape of a run
- regressions in harness-owned memory behavior are easier to spot before release

## Metrics To Track

### Harness Memory

- RSS for each harness-owned process
- heap used and heap total
- peak RSS and peak heap
- memory growth rate over time
- memory per simulated node
- memory per delivered event

### Harness-Owned State

- queue depth over time
- max queue depth
- recent-event cache size
- anomaly/sample buffer sizes
- retained in-memory record counts by bucket
- active timer / scheduled-delivery counts

### Separation Metrics

- harness RSS versus stack-under-test RSS
- harness memory as a percentage of total runtime memory
- memory added by summary and anomaly capture
- harness-only baseline versus full-stack runtime baseline

### Stress and Recovery Metrics

- memory slope during steady-state runs
- memory slope during chaos periods
- memory behavior during dark-node recovery and rejoin
- memory behavior during tail drain
- whether memory returns toward baseline after bursts

### Metric Rule

Every long-lived in-memory structure should have:

- a direct size metric
- an explicit bound or expected limit

## Proposed Milestones

### Milestone 1: Bound Everything

- audit every long-lived in-memory collection
- document limits
- tighten obvious hotspots

Outcome:

- harness memory behavior becomes more predictable without changing the public model

### Milestone 2: Thin Runtime Orchestration

- refactor live runtimes so more stateful pipeline behavior sits behind provider boundaries
- simplify hot-path bookkeeping where possible

Outcome:

- harness becomes more like a controller and less like an active runtime participant

### Milestone 3: Post-Run Analysis Bias

- move heavier interpretation toward report/summarize flows
- keep runtime capture simple and bounded

Outcome:

- better isolation between “running the test” and “understanding the test”

### Milestone 4: Memory Regression Checks

- add repeatable validation for harness memory behavior
- document release expectations around memory overhead

Outcome:

- stricter memory model becomes something we verify, not just something we intend

### Milestone 5: Reporting Confidence

- keep summary and comparison heuristics aligned with accepted, dropped, and ordered counters
- add regression checks for report correctness on adapter runs with duplicate injection
- verify report output against real consumer-path runs before release

Outcome:

- maintainers can trust that a `PASS`, `PASS WITH STRESS`, or duplicate-leak report reflects the actual pipeline counters

## Non-Goals For This Iteration

- redesigning the public package purpose
- removing the current adapter or pipeline-provider model
- chasing perfect zero-overhead instrumentation
- over-optimizing before real installed-package testing feedback arrives
- reintroducing report heuristics that treat expected dedupe suppression as leakage

## Release Intent

This iteration should aim for a release that is still practical to adopt, not a research rewrite.

Success means:

- the package remains easy to install and run
- the focused subpaths stay coherent with the top-level package surface
- the public stack model stays consistent
- the harness contributes less meaningful runtime memory overhead
- maintainers gain clearer confidence about what memory belongs to the harness versus the stack under test
- report output stays aligned with the actual counters emitted by the runtime

## Historical Baseline: `v0.2.6`

- `0.2.6` was the published baseline before the `0.3.0` stack-contract release line.
- Its reporting baseline included dedupe-aware adapter-run summaries, `@causal-order/transport` wall-clock artifact support, monitor-aware outage summaries, and the replay retry-backoff scenario with failed replay session and retry-horizon visibility.
- The `@causal-order/testing` flow was aligned with the published `@causal-order/transport/testing` consumer path.
- The `transport-sanity-mesh` profile provided a low-noise baseline for transport verification before heavier stress runs.
- `0.3.0` builds on that reporting baseline instead of treating expected dedupe drops as duplicate leakage.
