# Development and releasing

Requires Go 1.27+, golangci-lint v2, Node.js (only for changes under `web/`) and [Task](https://taskfile.dev/).

```bash
# Run static analysis (gofmt, go vet, go fix, golangci-lint, whitespace check)
task lint

# Run package unit tests with the race detector
task unit:test

# Run multi-process E2E system tests (master + multiple slaves + MCP bridge + harnesses)
task system:test

# Full CI pipeline: lint + unit & system tests (-race) + cross-platform release builds
task ci
```

## Releasing

Releases are published through the **Release** GitHub Actions workflow (`.github/workflows/release.yml`):

1. Trigger **Release** manually (`workflow_dispatch`) on `main` and select a SemVer bump (`patch`, `minor`, or `major`), or push an annotated `v*` tag directly.
2. CI runs static analysis, unit tests, and multi-process system tests against the target commit before tagging `vMAJOR.MINOR.PATCH`.
3. [GoReleaser](../.goreleaser.yaml) cross-compiles `darwin`/`linux` (`amd64`/`arm64`) archives with version, commit, and build timestamp metadata injected via `-ldflags`, publishes SHA-256 checksums to GitHub Releases, and updates the `orchestra` cask in [`cafecito-games/homebrew-tap`](https://github.com/cafecito-games/homebrew-tap) using `HOMEBREW_TAP_TOKEN`.
