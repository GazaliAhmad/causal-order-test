# Contributing

## Local Setup

```bash
npm install
npm run ci
```

This package is the deployment-style test harness for the full stack:

`@causal-order/transport -> [@causal-order/monitor] -> @causal-order/dedupe -> causal-order`

The published package declares those stack packages as peer dependencies. For local development in this repo, `npm install` is still enough because the workspace already resolves what the harness needs to build and test.

## Development Workflow

1. Make your change.
2. Run `npm run ci`.
3. Run `npm run release:check` before publishing changes that affect the packaged artifact or release flow.
4. Update `README.md`, `CHANGELOG.md`, or this file when behavior or release-facing docs change.

## Architecture Notes

- `@causal-order/testing` is the harness, not another runtime stage in the pipeline.
- Transport integrations plug in through the harness adapter contract.
- Dedupe and ordering now flow through a pipeline-provider boundary, with the default provider using the published `@causal-order/dedupe` and `causal-order` packages.
- The current public package model expects the consumer to install the full stack explicitly.
- The package also exposes focused subpaths for narrower usage: `@causal-order/testing/transport`, `@causal-order/testing/dedupe`, `@causal-order/testing/order`, and `@causal-order/testing/providers/default`.

## Publishing Expectations

- CI must pass on Node 22 and Node 24 on the default branch before publishing.
- Releases publish through GitHub Releases and the repository's GitHub Actions workflow; npm is not published manually from a development branch.
- The package metadata assumes the GitHub repo is `https://github.com/GazaliAhmad/causal-order-test`.
- The npm package name is `@causal-order/testing`.
- The current release target is `v0.3.1`, and the package version, lockfile, README, roadmap, and changelog must already describe the final `v0.3.1` release before merge and tagging.
- Publishing is intended to use npm Trusted Publisher with GitHub Actions OIDC rather than an `NPM_TOKEN` secret.
- The publish workflow is a single Node 24 job so one GitHub Release produces one npm publication attempt.
- Release validation should include `npm run ci`, `npm run pack:check`, `npm run publish:dry-run`, or the combined `npm run release:check`.
- The `v0.3.1` release flow is: finish the final versioned metadata on `release/0.3.1`, run the release gates, merge that exact revision to `main`, tag it `v0.3.1`, and create the GitHub Release so `.github/workflows/publish.yml` publishes that immutable revision to npm.
- The key repo files are:
- [`CI workflow`](https://github.com/GazaliAhmad/causal-order-test/blob/main/.github/workflows/ci.yml)
- [`Publish workflow`](https://github.com/GazaliAhmad/causal-order-test/blob/main/.github/workflows/publish.yml)
- [`CHANGELOG.md`](https://github.com/GazaliAhmad/causal-order-test/blob/main/CHANGELOG.md)
