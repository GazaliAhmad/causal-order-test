# Changelog

All notable changes to `@causal-order/testing` will be documented in this file.

## 0.2.0

- Added a pluggable pipeline provider boundary so `causal-order` and `@causal-order/dedupe` can be supplied through harness adapters instead of being hard-wired into the harness core.
- Added shared pipeline provider TypeScript interfaces and exported them from the package entrypoint for custom clock, dedupe, and ordering integrations.
- Added dynamic pipeline loading with a new `--pipeline <specifier>` runtime option while keeping the current `causal-order` and `@causal-order/dedupe` behavior as the default provider.
- Refactored the deployment and adapter runtimes to consume the new pipeline provider contract across standard, rejoin, and adapter-driven execution paths.
- Added focused package subpaths for narrower stack surfaces: `@causal-order/testing/transport`, `@causal-order/testing/dedupe`, `@causal-order/testing/order`, and `@causal-order/testing/providers/default`.
- Aligned the package metadata and docs around the full-stack peer dependency model for `@causal-order/transport`, `@causal-order/dedupe`, and `causal-order`.

## 0.1.1

- Added an adapter-driven runtime CLI so transport implementations can be exercised through the same deployment-style harness.
- Exported shared adapter TypeScript interfaces for custom harness integrations.
- Added a loopback adapter smoke path and packaged CLI wrapper coverage for the new adapter runtime entrypoint.

## 0.1.0

- Extracted the deployment-style runtime harness into a standalone package.
- Added package-relative workload profile loading for installed usage.
- Added CLI entrypoints for runtime execution and artifact summaries.
- Added npm-facing package metadata, keywords, and publish configuration for `@causal-order/testing`.
- Added wrapper executables under `bin/` so packaged CLI commands install cleanly for end users.
- Added a lightweight smoke test and release-check scripts for first-user and first-publish validation.
- Reworked the README to be more package-facing while retaining maintainer and repo-setup guidance.
- Added GitHub Actions CI and npm publish workflow scaffolding.
