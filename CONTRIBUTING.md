# Contributing

## Local Setup

```bash
npm install
npm run ci
```

## Development Workflow

1. Make your change.
2. Run `npm run ci`.
3. Update `README.md` or `CHANGELOG.md` when behavior or release-facing docs change.

## Publishing Expectations

- CI should pass on the default branch before publishing.
- Releases publish through GitHub Releases and the repo's GitHub Actions workflow.
- The package metadata assumes the GitHub repo is `https://github.com/GazaliAhmad/causal-order-test`.
- The npm package name is `@causal-order/testing`.
- Publishing is intended to use npm Trusted Publisher with GitHub Actions OIDC rather than an `NPM_TOKEN` secret.
- The key repo files are:
- [`CI workflow`](https://github.com/GazaliAhmad/causal-order-test/blob/main/.github/workflows/ci.yml)
- [`Publish workflow`](https://github.com/GazaliAhmad/causal-order-test/blob/main/.github/workflows/publish.yml)
- [`CHANGELOG.md`](https://github.com/GazaliAhmad/causal-order-test/blob/main/CHANGELOG.md)
